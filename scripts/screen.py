"""
大商いスクリーナー データ生成スクリプト

流れ:
  1. SEC の上場銘柄一覧と Polygon の型から、全米上場の普通株・ADR の一覧を作る
     （業種は SEC の SIC を scripts/sic_map.json で変換、時価総額は SEC の株式数 × 終値。控えは cache/sec_ref.json）
  2. Polygon grouped daily で日足（終値・出来高）を取得し、cache/daily/ に日付ごとに追記（取得記録は cache/fetch_log.json）
     株式分割は Polygon の分割一覧（cache/splits.json）を使い、計算の直前にメモリ上で調整する（ファイルは書き換えない）
  3. 売買代金5日平均・規模区分・騰落・RelVol・RS Rating・業種RS を計算
     （一覧にまだ載っていない上場直後の大商い銘柄は、Polygon の銘柄情報で普通株と確かめて補う）
  4. docs/data/YYYY-MM-DD.json と docs/data/index.json を書き出す

環境変数:
  POLYGON_API_KEY   必須
  SEC_USER_AGENT    必須（GitHub Secrets）。SEC へのアクセスに使う連絡先入りの User-Agent
  BACKFILL_DAYS     初回のみ。過去N営業日をまとめて取得（RS計算には約270日必要）
                    無料枠は5リクエスト/分なので270日で約55分かかる
  DRY_RUN           "true" なら日足を取得せず、分割一覧・調整内容・調整前後の値をログに出すだけ（何も書き換えない）
  DRY_ASOF          dry_run 用。この日までの日足で計算し、公開済みのその日の JSON と上位150を突き合わせる
"""
from __future__ import annotations

import json
import os
import re
import sys
import threading
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import requests

ROOT = Path(__file__).resolve().parent.parent
CACHE_DIR = ROOT / "cache" / "daily"   # 日付ごとに1ファイル（追記のみ・上書きしない）
FETCH_LOG = ROOT / "cache" / "fetch_log.json"  # 日足ファイルごとの取得日時と adjusted（分割の二重調整を防ぐ）
SPLITS_FILE = ROOT / "cache" / "splits.json"   # Polygon の分割一覧（キャッシュ期間内）
SPLITS_IGNORE = ROOT / "cache" / "splits_ignore.json"  # 人が判断して無視させる分割（誤った記録など）
UNIVERSE_FILE = ROOT / "cache" / "universe.parquet"    # 最後に作れた銘柄一覧（作れない日の代用）
SEC_REF = ROOT / "cache" / "sec_ref.json"              # SEC の SIC・株式数、Polygon の型・時価総額の控え
ET = ZoneInfo("America/New_York")
OUT_DIR = ROOT / "docs" / "data"
MAP_JA = json.loads((ROOT / "scripts" / "industry_ja.json").read_text(encoding="utf-8"))
THEME = json.loads((ROOT / "scripts" / "theme_overrides.json").read_text(encoding="utf-8"))

POLYGON_KEY = os.environ.get("POLYGON_API_KEY", "")
BACKFILL_DAYS = int(os.environ.get("BACKFILL_DAYS", "0") or 0)
DRY_RUN = os.environ.get("DRY_RUN", "").lower() == "true"
TOP_N = 150
LARGE_CUT, MID_CUT = 150, 750  # 時価総額順位の区切り
RS_LOOKBACK = 252              # 12ヶ月
CACHE_KEEP = 300               # キャッシュに残す営業日数
POLYGON_SLEEP = 12.5           # 無料枠 5req/分 → 12秒間隔
MIN_DV = 1_000_000             # 売買代金がこれ未満の銘柄はキャッシュしない（容量削減）
NEW_DAYS = 5                   # 取引日がこれ未満なら「上場N日目」の印をつける
RELVOL_MIN_DAYS = 20           # 取引日がこれ未満なら RelVol は出さない（平均出来高が当てにならない）
MAX_LOOKUP = 5                 # 一覧にない新規上場の候補を銘柄情報 API で確かめる上限（無料枠 5req/分）
NEW_LOOKBACK = 20              # 初出が直近この営業日数以内なら補完の候補（銘柄一覧への登録遅れに備える）
NEW_WARN_DAYS = 10             # 補完がこの営業日数を超えて続いたら（一覧に載らないままなら）警告
RS_WEIGHTS = {63: 0.4, 126: 0.2, 189: 0.2, 252: 0.2}  # 3/6/9/12ヶ月リターンの重み
# ティッカー変更（新: (旧, 変更日)）。計算の前にキャッシュ全体で、変更日より前の旧ティッカーの行を新ティッカーに
# 書き換えてつなぐ（RS・売買代金・前日比・RelVol・取引日数が連続する）。変更日以降の旧ティッカーは別銘柄として残す
TICKER_CHANGES = {
    "P": ("PSTG", "2026-04-17"),  # Pure Storage → Everpure
}
PRICE_FILL_DAYS = 5            # 終値の欠け（売買代金 $1M 未満でキャッシュにない日など）を補う最大営業日数
IND_RS_MIN_N = 3               # 業種RSを出す最低構成銘柄数
ADD_TYPES = {"CS", "ADRC"}     # 補完で受け入れる Polygon の type（普通株・ADR の普通株）
SPLIT_REFRESH_DAYS = 30        # 分割一覧は毎回、直近この日数分を取り直して足す
SPLIT_DUP_DAYS = 5             # 同じ銘柄・同じ比率の分割がこの日数以内に重複していたら1件にまとめる
UNIVERSE_MAX_AGE = 14          # 代用する銘柄一覧・控え（SEC の一覧、Polygon の型一覧）の許容日数
SEC_DOWN_AFTER = 5             # SEC へのアクセスがこの回数続けて失敗したら、その回はもう SEC に行かず控えで進める
SEC_UA = os.environ.get("SEC_USER_AGENT", "").strip()  # GitHub Secrets。SEC は連絡先入りの User-Agent を求める
SEC_INTERVAL = 0.11            # SEC は1秒10回まで
SEC_EXCHANGES = {"Nasdaq", "NYSE", "CBOE", "TXSE"}
TYPES_REFRESH_DAYS = 7         # Polygon の型一覧（CS・ADRC）を取り直す間隔
SUB_REFRESH_DAYS = 28          # submissions（SIC）を全社一巡させる日数
CF_REFRESH_DAYS = 7            # companyfacts（株式数）を全社一巡させる日数
SHARES_MAX_AGE = 400           # 株式数は提出からこの日数以内のものだけ使う
POLY_MCAP_PER_RUN = 40         # SEC から株式数が取れない銘柄（と ADR）を Polygon で埋める1回あたりの件数
POLY_MCAP_REFRESH_DAYS = 30    # Polygon で埋めた値を取り直す間隔
# 1回あたりの補完件数の上書き（ワークフローの手動実行の fill_limit）。切り替え直後の初回に ADR をまとめて埋める用
POLY_FILL_LIMIT = int(os.environ.get("POLY_FILL_LIMIT", "") or POLY_MCAP_PER_RUN)
POLY_FILL_RESERVE = 25         # SEC の取得と並行して ADR を埋めるとき、取得後に回す分として残す件数
DRY_ASOF = os.environ.get("DRY_ASOF", "").strip()      # dry_run 用: この日までの日足で計算し、その日の JSON と突き合わせる


# ---------------------------------------------------------------- 銘柄一覧（SEC） ----
# 母集団 = SEC の上場銘柄一覧（Nasdaq・NYSE・CBOE・TXSE）のうち、Polygon の型が普通株（CS）か ADR（ADRC）のもの。
# 業種は SEC の SIC コードを scripts/sic_map.json で Nasdaq 式の業種名に変換する（過去の上位150の銘柄は固定）。
# 時価総額 = 株式数 × 終値。株式数は SEC の XBRL（表紙の発行済株式数 dei を優先）。取れない銘柄は Polygon の
# market_cap で埋め、ADR は scripts/sec_overrides.json の比率で直す。参照データは cache/sec_ref.json にためて少しずつ更新する
def fetch_universe(cache: pd.DataFrame, splits: list[dict]) -> pd.DataFrame:
    """SEC 版の銘柄一覧を作る。取得できたら cache/universe.parquet に保存し、取得できなければ保存済みの一覧で代用する
    （14日より古い・存在しない場合は失敗させる）。"""
    try:
        df = build_universe_sec(cache, splits)
        if not DRY_RUN:
            # 日付は元にした SEC の一覧の日付（控えで代用した日は控えの日付。代用の期限が延びないように）
            df.assign(fetched_date=df.attrs.get("listing_at") or datetime.now(timezone.utc).date().isoformat()).to_parquet(
                UNIVERSE_FILE, index=False, compression="zstd")
        return df
    except (requests.RequestException, ValueError, KeyError, RuntimeError) as e:
        err = e
        print(f"[sec] 銘柄一覧を作れませんでした: {type(e).__name__}: {str(e)[:200]}", flush=True)
    if not UNIVERSE_FILE.exists():
        raise RuntimeError(f"銘柄一覧を作れず、保存済みの一覧（cache/universe.parquet）もありません: {err}")
    saved = pd.read_parquet(UNIVERSE_FILE)
    fetched = date.fromisoformat(str(saved["fetched_date"].iloc[0]))
    age = (datetime.now(timezone.utc).date() - fetched).days
    if age > UNIVERSE_MAX_AGE:
        raise RuntimeError(f"銘柄一覧を作れず、保存済みの一覧は {fetched}（{age}日前）で古すぎます: {err}")
    print(f"::warning::銘柄一覧を作れず、{fetched} 時点の一覧（cache/universe.parquet）で代用", flush=True)
    return saved.drop(columns=["fetched_date"])


_sec_session: requests.Session | None = None
_sec_last = 0.0


def sec_get(url: str) -> requests.Response:
    """SEC へのアクセス。1秒10回の制限に収まるよう間隔を空け、429/503 は待って取り直す。
    User-Agent は GitHub Secrets の SEC_USER_AGENT（連絡先入り。リポジトリには載せない）。"""
    global _sec_session, _sec_last
    if _sec_session is None:
        if not SEC_UA:
            raise RuntimeError("SEC_USER_AGENT が未設定です")
        _sec_session = requests.Session()
        _sec_session.headers.update({"User-Agent": SEC_UA, "Accept-Encoding": "gzip, deflate"})
    for attempt in range(4):
        wait = SEC_INTERVAL - (time.monotonic() - _sec_last)
        if wait > 0:
            time.sleep(wait)
        _sec_last = time.monotonic()
        r = _sec_session.get(url, timeout=30)
        if r.status_code in (429, 503):
            time.sleep(10 * (attempt + 1))
            continue
        return r
    return r


_sec_fail_streak = 0
_sec_failures = 0
_sec_down = False


def sec_try(url: str) -> requests.Response | None:
    """SEC へのアクセス。届かない・200/404 以外のときは None（呼び出し側は控えのまま進める）。
    続けて SEC_DOWN_AFTER 回失敗したら SEC が止まっているとみなし、その回はもうアクセスしない。"""
    global _sec_fail_streak, _sec_failures, _sec_down
    if _sec_down:
        _sec_failures += 1
        return None
    try:
        r = sec_get(url)
    except requests.RequestException as e:
        r, err = None, f"{type(e).__name__}"
    else:
        err = None if r.status_code in (200, 404) else f"HTTP {r.status_code}"
    if err is None:
        _sec_fail_streak = 0
        return r
    _sec_failures += 1
    _sec_fail_streak += 1
    if _sec_fail_streak >= SEC_DOWN_AFTER:
        _sec_down = True
        print(f"[sec] {SEC_DOWN_AFTER}回続けて届かないため、この回は SEC へのアクセスをやめて控えで進めます（最後: {err}）",
              flush=True)
    return None


def load_sec_ref() -> dict:
    ref = json.loads(SEC_REF.read_text(encoding="utf-8")) if SEC_REF.exists() else {}
    for k in ("companies", "types", "polygon"):
        ref.setdefault(k, {})
    return ref


def save_sec_ref(ref: dict) -> None:
    """1件1行で書く（毎日の差分が更新した行だけになるように）。"""
    parts = []
    for k in ("meta", "listing", "companies", "types", "polygon"):
        v = ref.get(k, {})
        if k == "meta":
            parts.append(f'"meta": {json.dumps(v, ensure_ascii=False)}')
            continue
        body = ",\n".join(f" {json.dumps(key)}: {json.dumps(v[key], ensure_ascii=False)}" for key in sorted(v))
        parts.append(f'"{k}": {{\n{body}\n}}')
    SEC_REF.write_text("{\n" + ",\n".join(parts) + "\n}\n", encoding="utf-8")


def _days_since(s: str | None, today: date) -> float:
    return (today - date.fromisoformat(s)).days if s else float("inf")


def _refresh_polygon_types(ref: dict, today: date) -> None:
    """Polygon の型一覧（CS・ADRC）を週1回取り直す。一覧にない銘柄は個別に確かめた結果も types に残る。"""
    meta = ref.setdefault("meta", {})
    if _days_since(meta.get("types_at"), today) < TYPES_REFRESH_DAYS:
        return
    try:
        _fetch_polygon_types(ref, today)
    except (requests.RequestException, ValueError, RuntimeError) as e:
        age = _days_since(meta.get("types_at"), today)
        if not ref["types"] or age > UNIVERSE_MAX_AGE:
            raise RuntimeError(f"Polygon の型一覧を取得できず、控えも使えません（{meta.get('types_at')}）: {e}")
        print(f"::warning::Polygon の型一覧を取得できず、{meta['types_at']} の控えで代用（{str(e)[:120]}）", flush=True)


def _fetch_polygon_types(ref: dict, today: date) -> None:
    meta = ref["meta"]
    got = {}
    for typ in sorted(ADD_TYPES):
        url = (f"https://api.polygon.io/v3/reference/tickers?market=stocks&active=true&type={typ}"
               f"&limit=1000&apiKey={POLYGON_KEY}")
        while url:
            _throttle()
            r = requests.get(url, timeout=60)
            if r.status_code != 200:
                raise RuntimeError(f"Polygon の型一覧 HTTP {r.status_code}")
            j = r.json()
            for x in j.get("results", []):
                got[x["ticker"]] = {"type": typ, "name": x.get("name"), "at": today.isoformat()}
            nu = j.get("next_url")
            url = f"{nu}&apiKey={POLYGON_KEY}" if nu else None
    if len(got) < 3000:
        raise RuntimeError(f"Polygon の型一覧が少なすぎます（{len(got)}件）")
    # 一覧から消えた銘柄は型を落とす（個別に確かめた CS/ADRC 以外の型の記録は残す）
    ref["types"] = {**{t: v for t, v in ref["types"].items() if v.get("type") not in ADD_TYPES}, **got}
    meta["types_at"] = today.isoformat()
    print(f"[polygon] 型一覧 CS・ADRC {len(got)}件", flush=True)


def _pick_shares(facts: dict, today: date) -> dict:
    """companyfacts から株式数の候補を取り出す。提出から SHARES_MAX_AGE 日以内のものだけ。
    dei = 表紙の発行済株式数（提出日時点）、common = 貸借対照表日の発行済株式数、wavg = 直近四半期の期中平均。"""
    out = {}
    for key, tax, tag in (("dei", "dei", "EntityCommonStockSharesOutstanding"),
                          ("common", "us-gaap", "CommonStockSharesOutstanding"),
                          ("wavg", "us-gaap", "WeightedAverageNumberOfSharesOutstandingBasic")):
        u = [x for x in facts.get(tax, {}).get(tag, {}).get("units", {}).get("shares", [])
             if _days_since(x.get("filed"), today) <= SHARES_MAX_AGE and x.get("val")]
        if not u:
            continue
        if key == "wavg":
            e = max(x["end"] for x in u)
            cand = [x for x in u if x["end"] == e]
            x = min(cand, key=lambda x: (date.fromisoformat(x["end"]) - date.fromisoformat(x.get("start", x["end"]))).days)
        else:
            x = max(u, key=lambda x: (x["end"], x["filed"]))
        out[key] = [x["val"], x["end"], x["filed"]]
    return out


def _refresh_companies(ref: dict, ciks: list[int], today: date) -> None:
    """submissions（SIC）と companyfacts（株式数）を、未取得の会社と古くなった会社から取る。
    submissions は SUB_REFRESH_DAYS 日、companyfacts は CF_REFRESH_DAYS 日で一巡する。"""
    comp = ref["companies"]
    n_sub = n_cf = 0
    t0 = time.monotonic()
    sub_quota = len(ciks) // SUB_REFRESH_DAYS + 1
    cf_quota = len(ciks) // CF_REFRESH_DAYS + 1
    by_sub = sorted(ciks, key=lambda c: comp.get(str(c), {}).get("sub_at") or "")
    by_cf = sorted(ciks, key=lambda c: comp.get(str(c), {}).get("cf_at") or "")
    for c in by_sub:
        e = comp.setdefault(str(c), {})
        if e.get("sub_at") and (n_sub >= sub_quota or _days_since(e["sub_at"], today) < SUB_REFRESH_DAYS):
            continue
        r = sec_try(f"https://data.sec.gov/submissions/CIK{c:010d}.json")
        if r is not None and r.status_code == 200:
            j = r.json()
            e.update(sic=j.get("sic") or "", sec_name=j.get("name"), sub_at=today.isoformat())
            n_sub += 1
    for c in by_cf:
        e = comp.setdefault(str(c), {})
        if e.get("cf_at") and (n_cf >= cf_quota or _days_since(e["cf_at"], today) < CF_REFRESH_DAYS):
            continue
        r = sec_try(f"https://data.sec.gov/api/xbrl/companyfacts/CIK{c:010d}.json")
        if r is None:  # 届かなかった: 控えのまま、次の回に取り直す
            continue
        if r.status_code == 200:
            e["shares"] = _pick_shares(r.json().get("facts", {}), today)
        else:  # 404: XBRL の開示がまだない（上場直後・銀行など）
            e["shares"] = {}
        e["cf_at"] = today.isoformat()
        n_cf += 1
    print(f"[sec] submissions {n_sub}社・companyfacts {n_cf}社を更新（{time.monotonic() - t0:.0f}秒）", flush=True)


def _refresh_frames(ref: dict, today: date) -> None:
    """frames（表紙の発行済株式数を全社一括）で、直近2四半期に新しく出た値を毎日取り込む。"""
    q = (today.month - 1) // 3 + 1
    periods = [(today.year, q), (today.year - (q == 1), 4 if q == 1 else q - 1)]
    n = 0
    for y, qq in periods:
        r = sec_try(f"https://data.sec.gov/api/xbrl/frames/dei/EntityCommonStockSharesOutstanding/shares/CY{y}Q{qq}I.json")
        if r is None or r.status_code != 200:
            continue
        for x in r.json().get("data", []):
            e = ref["companies"].get(str(x["cik"]))
            if e is None:
                continue
            cur = e.setdefault("shares", {}).get("dei")
            if cur is None or x["end"] > cur[1]:
                e["shares"]["dei"] = [x["val"], x["end"], None]
                n += 1
    print(f"[sec] frames で表紙の株式数を {n}社更新", flush=True)


def _frames_latest() -> dict:
    """直近6四半期の frames から、会社ごとの最新の表紙の発行済株式数（ADR の補完の順番づけ用）。"""
    today = datetime.now(timezone.utc).date()
    y, q = today.year, (today.month - 1) // 3 + 1
    out = {}
    for _ in range(6):
        r = sec_try(f"https://data.sec.gov/api/xbrl/frames/dei/EntityCommonStockSharesOutstanding/shares/CY{y}Q{q}I.json")
        if r is not None and r.status_code == 200:
            for x in r.json().get("data", []):
                out.setdefault(x["cik"], x["val"])
        y, q = (y - 1, 4) if q == 1 else (y, q - 1)
    return out


def _fill_polygon(ref: dict, tk: str, px, today: date):
    """Polygon の銘柄情報から株式数を取って ref["polygon"] に残す。weighted_shares_outstanding（全クラス合計・
    ADR は ADR 1株あたり）を使い、なければ market_cap ÷ 終値。"""
    info = polygon_ticker(tk)
    if not info:  # 取れなかった: 記録せず次の回に取り直す
        return None
    mc, w = info.get("market_cap"), info.get("weighted_shares_outstanding")
    shares = w or (mc / px if mc and px is not None and pd.notna(px) and px > 0 else None)
    ref["polygon"][tk] = {"shares": shares, "market_cap": mc, "at": today.isoformat()}
    return shares


def _split_factor(ticker: str, since: str, asof: str, splits: list[dict]) -> float:
    k = 1.0
    for s in splits:
        if s["ticker"] == ticker and since < s["execution_date"] <= asof:
            k *= s["split_to"] / s["split_from"]
    return k


def build_universe_sec(cache: pd.DataFrame, splits: list[dict]) -> pd.DataFrame:
    """symbol, name, mcap, sector, industry を返す（Nasdaq 版と同じ形）。"""
    today = datetime.now(timezone.utc).date()
    ref = load_sec_ref()
    meta = ref.setdefault("meta", {})
    # SEC の上場銘柄一覧。取れたら控え（ref["listing"]）を更新し、取れなければ控えで代用する（14日まで）
    r = sec_try("https://www.sec.gov/files/company_tickers_exchange.json")
    rows = None
    if r is not None and r.status_code == 200:
        got = [x for x in r.json()["data"] if x[3] in SEC_EXCHANGES]
        if len(got) >= 5000:
            rows = got
            ref["listing"] = {x[2]: [x[0], x[3]] for x in rows}
            meta["listing_at"] = today.isoformat()
        else:
            print(f"[sec] 上場銘柄一覧が少なすぎます（{len(got)}件）", flush=True)
    if rows is None:
        age = _days_since(meta.get("listing_at"), today)
        if not ref.get("listing") or age > UNIVERSE_MAX_AGE:
            raise RuntimeError(f"SEC の上場銘柄一覧を取得できず、控えも使えません（{meta.get('listing_at')}）")
        rows = [[cik, None, tk, exch] for tk, (cik, exch) in ref["listing"].items()]
        print(f"::warning::SEC の上場銘柄一覧を取得できず、{meta['listing_at']} の控えで代用", flush=True)
    _refresh_polygon_types(ref, today)
    types = ref["types"]
    # 型一覧にない銘柄は、直近の売買代金が大きいものから個別に確かめる（型一覧は週1回なので、その間の新規上場など）
    cache = cache.copy()
    cache["date"] = pd.to_datetime(cache["date"])
    asof = cache["date"].max()
    dates = sorted(cache["date"].unique())
    recent = cache[cache["date"].isin(dates[-5:])]
    dv5 = (recent["close"] * recent["volume"]).groupby(recent["symbol"]).sum() / 5
    close = cache[cache["date"] == asof].set_index("symbol")["close"]
    sym = {x[2]: x[2].replace("-", ".") for x in rows}
    unknown = sorted((s for s in sym.values() if s not in types and s in dv5.index), key=lambda s: -dv5[s])
    for s in unknown[:MAX_LOOKUP]:
        info = polygon_ticker(s)
        if info is not None:
            types[s] = {"type": info.get("type"), "name": info.get("name"), "at": today.isoformat()}
            print(f"[polygon] 型を確認 {s}: {info.get('type')}", flush=True)
    rows = [x for x in rows if types.get(sym[x[2]], {}).get("type") in ADD_TYPES]
    ciks = sorted({x[0] for x in rows})
    print(f"[sec] 上場銘柄 {len(rows)}（{len(ciks)}社）が普通株・ADR", flush=True)
    ov = json.loads((ROOT / "scripts" / "sec_overrides.json").read_text(encoding="utf-8"))
    adr_ratio, force_poly = ov.get("adr_ratio", {}), set(ov.get("use_polygon", {}))
    # 表に出る売買代金上位150（ETF などを除いた母集団の中で）
    top_dv = set(dv5.reindex(list({sym[x[2]] for x in rows})).dropna().nlargest(TOP_N).index)

    # ADR は SEC の取得と並行して Polygon で埋める（SEC は1秒10回、Polygon は1分5回で、制限は別々）。
    # 並べる順は、表に出る売買代金上位150 → SEC の表紙の株式数（frames、普通株ベース）× 終値 の大きい順
    used = []
    due = lambda t: t in dv5.index and _days_since(ref["polygon"].get(t, {}).get("at"), today) >= POLY_MCAP_REFRESH_DAYS
    est = _frames_latest()
    cik_of = {sym[x[2]]: x[0] for x in rows}
    adr_q = sorted((t for t in cik_of if types[t].get("type") == "ADRC" and t not in adr_ratio and due(t)),
                   key=lambda t: (t not in top_dv, -est.get(cik_of[t], 0) * (close.get(t) or 0)))
    budget = max(0, POLY_FILL_LIMIT - min(POLY_FILL_RESERVE, POLY_FILL_LIMIT // 2))

    def fill_adrs():
        for t in adr_q[:budget]:
            _fill_polygon(ref, t, close.get(t), today)
            used.append(t)

    th = threading.Thread(target=fill_adrs, daemon=True)
    th.start()
    _refresh_companies(ref, ciks, today)
    _refresh_frames(ref, today)
    th.join()
    if used:
        print(f"[polygon] SEC の取得と並行して ADR を {len(used)}件補完（ADR の残り {max(0, len(adr_q) - len(used))}件）",
              flush=True)

    sic_map = json.loads((ROOT / "scripts" / "sic_map.json").read_text(encoding="utf-8"))
    asof_s = asof.date().isoformat()
    out, need_poly = [], []
    for cik, tk, exch in ((x[0], sym[x[2]], x[3]) for x in rows):
        e = ref["companies"].get(str(cik), {})
        pin = sic_map["tickers"].get(tk)
        m = pin or sic_map["sic"].get(e.get("sic") or "", {})
        sh, src = None, None
        s = e.get("shares", {})
        # ADR の SEC の株式数は普通株の数で、ADR 1株あたりの比率が分からない。比率を上書き表に書いた銘柄以外は
        # Polygon の値だけを使い、まだ取れていなければ時価総額は空（規模は「—」、順位にも入れない）
        is_adr = types[tk].get("type") == "ADRC" and tk not in adr_ratio
        if tk not in force_poly and not is_adr:
            for key in ("dei", "common"):
                if s.get(key):
                    sh, src = s[key][0] * _split_factor(tk, s[key][1], asof_s, splits), key
                    break
        if sh is not None and tk in adr_ratio:
            sh /= adr_ratio[tk]
        if sh is None:
            p = ref["polygon"].get(tk)
            if p and p.get("shares"):
                sh, src = p["shares"] * _split_factor(tk, p["at"], asof_s, splits), "polygon"
            elif s.get("wavg") and tk not in force_poly and not is_adr:
                sh, src = s["wavg"][0] * _split_factor(tk, s["wavg"][1], asof_s, splits), "wavg"
            if tk in dv5.index and (p is None or _days_since(p.get("at"), today) >= POLY_MCAP_REFRESH_DAYS):
                # 順番: 表に出る売買代金上位150の銘柄（ADR・Class A/B の会社など）→ 残りの ADR を SEC の値
                # （普通株ベースなので大きめ）で大きい順 → ほかの銘柄を売買代金の多い順
                sec_est = (s.get("dei") or s.get("common") or s.get("wavg") or [0])[0] * (close.get(tk) or 0)
                key = ((0, -dv5.get(tk, 0)) if tk in top_dv else (1, -sec_est) if is_adr else (2, -dv5.get(tk, 0)))
                need_poly.append((key, tk))
        px = close.get(tk)
        out.append({"symbol": tk, "name": types[tk].get("name") or e.get("sec_name") or tk,
                    "mcap": sh * px if sh and pd.notna(px) else np.nan,
                    "sector": m.get("sector", "Unclassified"), "industry": m.get("industry", "Unclassified"),
                    "cik": cik, "shares_src": src, "mcap_pending": is_adr and sh is None})
    # SEC から株式数が取れない銘柄と ADR は Polygon の銘柄情報で埋める（1回 POLY_MCAP_PER_RUN 件）。
    # 株式数は weighted_shares_outstanding（全クラス合計。Class A/B の会社も Nasdaq の時価総額と一致した）。
    # なければ market_cap ÷ 終値。株式数として残し、日々の終値を掛け直す
    need_poly = [tk for _, tk in sorted(need_poly)]
    filled = []
    for tk in need_poly[:max(0, POLY_FILL_LIMIT - len(used))]:
        px = close.get(tk)
        shares = _fill_polygon(ref, tk, px, today)
        filled.append(tk)
        if shares and pd.notna(px):
            for o in out:
                if o["symbol"] == tk:
                    o["mcap"], o["shares_src"], o["mcap_pending"] = shares * px, "polygon", False
    if filled:
        print(f"[polygon] 時価総額で株式数を補完 {len(filled)}件（残り {max(0, len(need_poly) - len(filled))}件）: "
              f"{', '.join(filled)}", flush=True)
    if _sec_failures:
        print(f"::warning::SEC に届かなかったリクエストが {_sec_failures}件。届かなかった会社の業種・株式数は控え"
              f"（cache/sec_ref.json）のまま使い、次の回に取り直します", flush=True)
    if not DRY_RUN:
        save_sec_ref(ref)
    df = pd.DataFrame(out).drop_duplicates("symbol")
    df.attrs["listing_at"] = meta.get("listing_at")
    src = df["shares_src"].fillna("なし").value_counts().to_dict()
    print(f"[sec] 母集団 {len(df)}銘柄。株式数の出どころ {src}", flush=True)
    return df


# ---------------------------------------------------------------- Polygon ---
class NotYetPublished(Exception):
    """無料枠ではまだ配信されていない日（直近営業日は確定が遅れる）。"""


_last_call = 0.0


def _throttle() -> None:
    """Polygon 無料枠（5回/分）に収まるよう、すべての呼び出しの間を POLYGON_SLEEP 秒空ける。"""
    global _last_call
    wait = POLYGON_SLEEP - (time.monotonic() - _last_call)
    if _last_call and wait > 0:
        time.sleep(wait)
    _last_call = time.monotonic()


def polygon_grouped(day: date) -> pd.DataFrame | None:
    """1営業日分の日足。分割の調整は計算時に自前で行うので、未調整（adjusted=false）で取る。"""
    url = f"https://api.polygon.io/v2/aggs/grouped/locale/us/market/stocks/{day.isoformat()}"
    for attempt in range(4):
        _throttle()
        r = requests.get(url, params={"adjusted": "false", "apiKey": POLYGON_KEY}, timeout=60)
        if r.status_code == 429:
            time.sleep(60)
            continue
        if r.status_code == 403:
            raise NotYetPublished(day.isoformat())
        r.raise_for_status()
        js = r.json()
        if js.get("resultsCount", 0) == 0:
            return None  # 休場日
        df = pd.DataFrame(js["results"])[["T", "c", "v", "o"]]
        df.columns = ["symbol", "close", "volume", "open"]
        df["date"] = pd.Timestamp(day)
        return df
    raise RuntimeError("Polygon rate limit: giving up")


def polygon_ticker(symbol: str) -> dict | None:
    """銘柄情報（type・社名・時価総額など）。取れなければ None（候補を見送るだけで処理は続ける）。"""
    url = f"https://api.polygon.io/v3/reference/tickers/{symbol}"
    for attempt in range(3):
        _throttle()
        try:
            r = requests.get(url, params={"apiKey": POLYGON_KEY}, timeout=30)
        except requests.RequestException as e:
            print(f"[polygon] 銘柄情報 {symbol}: 通信エラー {e}", flush=True)
            return None
        if r.status_code == 429:
            time.sleep(60)
            continue
        if r.status_code != 200:
            print(f"[polygon] 銘柄情報 {symbol}: HTTP {r.status_code} {r.text[:200]}", flush=True)
            return None
        return r.json().get("results") or None
    print(f"[polygon] 銘柄情報 {symbol}: rate limit のため見送り", flush=True)
    return None


def polygon_splits(since: date) -> list | None:
    """実施日が since 以降の分割一覧（全銘柄）。取れなければ None。"""
    url = "https://api.polygon.io/v3/reference/splits"
    params = {"execution_date.gte": since.isoformat(), "limit": 1000, "order": "asc",
              "sort": "execution_date", "apiKey": POLYGON_KEY}
    out = []
    while url:
        for attempt in range(3):
            _throttle()
            try:
                r = requests.get(url, params=params, timeout=60)
            except requests.RequestException as e:
                print(f"[polygon] 分割一覧: 通信エラー {e}", flush=True)
                return None
            if r.status_code != 429:
                break
            time.sleep(60)
        if r.status_code != 200:
            print(f"[polygon] 分割一覧: HTTP {r.status_code} {r.text[:200]}", flush=True)
            return None
        js = r.json()
        out += js.get("results", [])
        url = js.get("next_url")
        params = {"apiKey": POLYGON_KEY}  # next_url にはカーソルなどが入っている
    return out


# ---------------------------------------------------------------- 取得記録・分割 ---
def load_fetch_log() -> dict:
    if FETCH_LOG.exists():
        return json.loads(FETCH_LOG.read_text(encoding="utf-8"))
    return {"files": {}, "boundary": {}}


def save_fetch_log(log: dict) -> None:
    FETCH_LOG.write_text(json.dumps(log, ensure_ascii=False, indent=1), encoding="utf-8")


def load_splits(cache_start: date, persist: bool) -> list[dict]:
    """保存済みの分割一覧を読み、API で直近分（初回はキャッシュ期間全体）を取り直して足す。
    API が失敗しても保存済みの一覧で続ける（調整漏れは安全装置の警告で気づける）。"""
    stored = (json.loads(SPLITS_FILE.read_text(encoding="utf-8")) if SPLITS_FILE.exists()
              else {"covered_from": None, "splits": []})
    covered = stored.get("covered_from")
    since = (cache_start if not covered or covered > cache_start.isoformat()
             else datetime.now(timezone.utc).date() - timedelta(days=SPLIT_REFRESH_DAYS))
    got = polygon_splits(since)
    splits = {(x["ticker"], x["execution_date"]): x for x in stored["splits"]}
    if got is None:
        print("::warning::Polygon の分割一覧を更新できませんでした。保存済みの一覧で調整します", flush=True)
    else:
        print(f"[split] 分割一覧 {since} 以降 {len(got)}件を取得", flush=True)
        for x in got:
            if x.get("split_from") and x.get("split_to"):
                splits[(x["ticker"], x["execution_date"])] = {
                    "ticker": x["ticker"], "execution_date": x["execution_date"],
                    "split_from": x["split_from"], "split_to": x["split_to"]}
        covered = min(covered or since.isoformat(), since.isoformat())
    out = sorted((v for v in splits.values() if v["execution_date"] >= cache_start.isoformat()),
                 key=lambda x: (x["execution_date"], x["ticker"]))
    if persist and got is not None:
        # 1件1行で書く（差分が追記だけになるように）
        body = ",\n".join(" " + json.dumps(x, ensure_ascii=False) for x in out)
        SPLITS_FILE.write_text(f'{{"covered_from": "{covered}", "splits": [\n{body}\n]}}\n', encoding="utf-8")
    return out


def _fetch_et(entry: dict) -> date:
    return datetime.fromisoformat(entry["fetched_at"].replace("Z", "+00:00")).astimezone(ET).date()


def adjust_splits(cache: pd.DataFrame, splits: list[dict], log: dict, asof: pd.Timestamp,
                  watch: set | None = None) -> tuple[pd.DataFrame, dict]:
    """分割をメモリ上で調整する。当てるのは実施日が asof 以前の分割と、asof の日のファイルがすでに反映している
    分割（adjusted=true の旧ファイルでは、実施日前日のセッションが取得時点で調整済みのことがある）。
    実施日より前の行のうち、その分割がまだ反映されていない行だけ価格を分割比で割り、出来高を掛ける。
      - adjusted=false で取ったファイル: 常に未反映
      - adjusted=true で取ったファイル: 取得日（米東部）が実施日より前なら未反映、後なら反映済み。
        取得日が実施日と同じ日は境目があいまいなので、値動きで判定して log["boundary"] に記録する
    1つの行に1つの分割を当てるのは最大1回なので二重調整は起きない。"""
    cache = cache.copy()
    cache["date"] = pd.to_datetime(cache["date"])
    files = log.get("files", {})
    boundary = log.setdefault("boundary", {})
    info = {}
    for d in cache["date"].unique():
        e = files.get(pd.Timestamp(d).strftime("%Y-%m-%d"))
        if e is None:  # 記録がない日は翌日に adjusted=true で取ったものとみなす
            info[pd.Timestamp(d)] = (True, (pd.Timestamp(d) + pd.Timedelta(days=1)).date(), None)
        else:
            info[pd.Timestamp(d)] = (bool(e["adjusted"]), _fetch_et(e), e["fetched_at"])
    syms = set(cache["symbol"])
    pos = {d: i for i, d in enumerate(sorted(cache["date"].unique()))}
    rep = {"applied": [], "boundary": [], "warnings": [], "ignored": []}
    ignored_log = log.setdefault("ignored_splits", {})
    manual = _load_ignore()
    splits = _dedupe_splits(splits, cache, info, rep)
    for sp in splits:
        t, S = sp["ticker"], pd.Timestamp(sp["execution_date"])
        k = sp["split_to"] / sp["split_from"]
        if t not in syms or k <= 0 or abs(np.log(k)) < 1e-9:
            continue
        key = f"{t}@{S.date()}"
        # 無視する分割: 人が指定したもの、または生の終値に段差がないもの。警告は分割ごとに一度だけ
        why = manual.get(key) or ("生の終値に分割比の段差がない" if _raw_step(cache, info, pos, t, S, k) is False else None)
        if why:
            rep["ignored"].append((key, why))
            if key not in ignored_log:
                ignored_log[key] = {"reason": why, "ratio": k, "first_seen": str(asof.date())}
                print(f"::warning::{t} の {S.date()} の分割（比 {k:g}）を無視しました: {why}", flush=True)
            continue
        m = (cache["symbol"] == t) & (cache["date"] < S)
        if not m.any():
            continue
        status = {}
        for d in cache.loc[m, "date"].unique():
            adj, fet, _ = info[pd.Timestamp(d)]
            if not adj or fet < S.date():
                status[d] = "unreflected"
            elif fet > S.date():
                status[d] = "reflected"
            else:
                status[d] = None  # 境目
        amb = [d for d, v in status.items() if v is None]
        if amb:
            key = f"{t}@{S.date()}"
            if key in boundary:
                st = boundary[key]["status"]
            else:
                st, detail = _judge_boundary(cache, t, S, k, max(amb), status)
                d0 = pd.Timestamp(max(amb)).strftime("%Y-%m-%d")
                b = {"status": st, "by": "price", "file": d0, "fetched_at": info[pd.Timestamp(max(amb))][2], **detail}
                if st is None:  # 比べる終値がない（実施日前後の行がない）。記録せず、今回は未反映として扱う
                    st = "unreflected"
                else:
                    boundary[key] = b
                rep["boundary"].append((key, b | {"status": st}))
            for d in amb:
                status[d] = st
        # 実施日が asof より後の分割は、asof の日のファイルが反映済みのときだけ当てる（それ以外は将来の分割）
        if S > asof and status.get(asof) != "reflected":
            continue
        need = cache["date"].isin([d for d, v in status.items() if v == "unreflected"]) & m
        if need.any():
            cache.loc[need, ["close", "open"]] = cache.loc[need, ["close", "open"]] / k
            cache.loc[need, "volume"] = cache.loc[need, "volume"] * k
            rep["applied"].append({"ticker": t, "date": str(S.date()), "ratio": k, "rows": int(need.sum()),
                                   "from": str(cache.loc[need, "date"].min().date()),
                                   "to": str(cache.loc[need, "date"].max().date())})
        # 安全装置: 調整した・境目を判定した分割について、調整後の実施日前後の段差を見る
        if (need.any() or amb) and (watch is None or t in watch):
            w = _check_step(cache, t, S, k, pos)
            if w:
                rep["warnings"].append(w)
                print(f"::warning::{w}", flush=True)
    return cache, rep


def _load_ignore() -> dict:
    """cache/splits_ignore.json: [{"ticker", "execution_date", "reason"}]"""
    if not SPLITS_IGNORE.exists():
        return {}
    return {f"{x['ticker']}@{x['execution_date']}": f"手動で無視（{x.get('reason', '')}）"
            for x in json.loads(SPLITS_IGNORE.read_text(encoding="utf-8"))}


def _raw_step(cache, info, pos, t, S, k) -> bool | None:
    """実施日の前後がどちらも adjusted=false のファイルで、隣り合う営業日の終値があるとき、
    分割比に見合う段差があるか（True/False）。確かめられないとき（旧ファイル・行がない・比が小さい）は None。"""
    if abs(np.log(k)) < np.log(1.25):
        return None
    s = cache[cache["symbol"] == t].set_index("date")["close"].sort_index()
    before, after = s[s.index < S], s[s.index >= S]
    if before.empty or after.empty:
        return None
    d0, d1 = before.index[-1], after.index[0]
    if info[d0][0] or info[d1][0] or pos[d1] - pos[d0] != 1:
        return None
    r = float(after.iloc[0] / before.iloc[-1])
    return abs(np.log(r) + np.log(k)) < abs(np.log(r))  # 「段差なし」より「分割比の段差」に近い


def _dedupe_splits(splits, cache, info, rep) -> list[dict]:
    """同じ銘柄・同じ比率の分割が SPLIT_DUP_DAYS 日以内に重複していたら1件にまとめる。
    生の終値で段差が確かめられた日を優先し、次に段差がないと分かっている日を除いた中で遅いもの、なければ遅いほうを残す。"""
    pos = {d: i for i, d in enumerate(sorted(cache["date"].unique()))}
    out, groups = [], {}
    for x in sorted(splits, key=lambda x: (x["ticker"], x["execution_date"])):
        g = groups.setdefault((x["ticker"], x["split_from"], x["split_to"]), [])
        if g and (pd.Timestamp(x["execution_date"]) - pd.Timestamp(g[-1][-1]["execution_date"])).days <= SPLIT_DUP_DAYS:
            g[-1].append(x)
        else:
            g.append([x])
    syms = set(cache["symbol"])
    for (t, f, to), clusters in groups.items():
        for c in clusters:
            keep = c[-1]
            if len(c) > 1:
                if t in syms:
                    chk = [(x, _raw_step(cache, info, pos, t, pd.Timestamp(x["execution_date"]), to / f)) for x in c]
                    ok = [x for x, v in chk if v is True] or [x for x, v in chk if v is not False] or c
                    keep = ok[-1]
                rep.setdefault("deduped", []).append((t, [x["execution_date"] for x in c], keep["execution_date"]))
            out.append(keep)
    return sorted(out, key=lambda x: (x["execution_date"], x["ticker"]))


def _clean_splits(splits: list[dict]) -> list[dict]:
    """株式数の補正用: 手動で無視させた分割を除き、同じ銘柄・同じ比率で数日以内に重なった分割は遅いほうだけ残す。"""
    manual = _load_ignore()
    out = []
    for x in sorted(splits, key=lambda x: (x["ticker"], x["execution_date"])):
        if f"{x['ticker']}@{x['execution_date']}" in manual:
            continue
        if (out and out[-1]["ticker"] == x["ticker"] and out[-1]["split_from"] == x["split_from"]
                and out[-1]["split_to"] == x["split_to"]
                and (pd.Timestamp(x["execution_date"]) - pd.Timestamp(out[-1]["execution_date"])).days <= SPLIT_DUP_DAYS):
            out[-1] = x
            continue
        out.append(x)
    return out


def _judge_boundary(cache, t, S, k, d0, status) -> tuple[str, dict]:
    """境目のファイル（実施日当日に adjusted=true で取得）が分割を反映済みかを値動きで判定する。
    境目の日の終値 c0 を「未反映（c0/k）」「反映済み（c0）」の2通りに読み、前の日の終値 cp と
    実施日以降の最初の終値 c1 につながるほう（前後の段差の合計が小さいほう）を採る。
    見分けがつかないとき（分割比が小さい・差が小さい）は未反映とし、警告を出す。"""
    s = cache[cache["symbol"] == t].set_index("date")["close"].sort_index()
    d0 = pd.Timestamp(d0)
    c0 = s.get(d0)
    after, prior = s[s.index >= S], s[s.index < d0]
    if c0 is None or (after.empty and prior.empty):
        return None, {"note": "比べる終値がないため判定せず（今回は未反映として扱い、記録しない）"}
    c1 = None if after.empty else float(after.iloc[0])

    def gap(x: str) -> float:
        c0x = c0 / k if x == "unreflected" else c0
        g = 0.0 if c1 is None else abs(np.log(c1 / c0x))
        if not prior.empty:
            ps = status.get(prior.index[-1])
            cp = prior.iloc[-1] / k if (ps == "unreflected" or (ps is None and x == "unreflected")) else prior.iloc[-1]
            g += abs(np.log(c0x / cp))
        return float(g)
    g_un, g_re = gap("unreflected"), gap("reflected")
    detail = {"close_prev": None if prior.empty else round(float(prior.iloc[-1]), 4),
              "close_boundary": round(float(c0), 4), "close_after": None if c1 is None else round(c1, 4), "ratio": k,
              "gap_if_unreflected": round(g_un, 4), "gap_if_reflected": round(g_re, 4)}
    if abs(np.log(k)) < np.log(1.15) or abs(g_un - g_re) < 0.5 * abs(np.log(k)):
        print(f"::warning::{t} の {S.date()} の分割（比 {k:g}）は境目の判定ができないため未反映とみなしました", flush=True)
        return "unreflected", detail | {"note": "判定不能のため未反映とみなした"}
    return ("unreflected" if g_un < g_re else "reflected"), detail


def _check_step(cache, t, S, k, pos) -> str | None:
    """調整後の終値で、実施日の前後（実施日前の数日と実施日）に分割比に近い段差（調整漏れ）や
    逆向きの段差（二重調整）が残っていないか。"""
    if abs(np.log(k)) < np.log(1.25):
        return None
    s = cache[cache["symbol"] == t].set_index("date")["close"].sort_index()
    w = pd.concat([s[s.index < S].tail(6), s[s.index >= S].head(1)])
    if len(w) < 2:
        return None
    # 売買の少ない銘柄はキャッシュの日付が飛ぶ。間が空いた2日の比較は値動きと区別できないので、隣り合う営業日だけ見る
    tol = 0.25 * abs(np.log(k))
    for i in range(1, len(w)):
        d_prev, d = w.index[i - 1], w.index[i]
        if pos[d] - pos[d_prev] != 1:
            continue
        r = float(w.iloc[i] / w.iloc[i - 1])
        if abs(np.log(r) + np.log(k)) < tol:
            return (f"{t} の {S.date()} の分割（比 {k:g}）: 調整後も {d.date()} に分割比に近い段差が残っています"
                    f"（{r - 1:+.1%}）。調整漏れの疑い")
        if abs(np.log(r) - np.log(k)) < tol:
            return (f"{t} の {S.date()} の分割（比 {k:g}）: 調整後の {d.date()} に逆向きの段差があります"
                    f"（{r - 1:+.1%}）。二重調整の疑い")
    return None


def load_cache() -> pd.DataFrame:
    files = sorted(CACHE_DIR.glob("????-??-??.parquet"))[-CACHE_KEEP:]
    if not files:
        return pd.DataFrame(columns=["symbol", "close", "volume", "open", "date"])
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)


def save_day(df: pd.DataFrame, d: date, log: dict) -> None:
    """1営業日分を1ファイルに保存。既存ファイルは書き換えないので Git 履歴が膨らまない。
    取得日時と adjusted=false を取得記録に残す（分割の調整で使う）。"""
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    df = df[df["close"] * df["volume"] >= MIN_DV]          # 低流動性を捨てて容量削減
    df.to_parquet(CACHE_DIR / f"{d.isoformat()}.parquet", index=False, compression="zstd")
    log.setdefault("files", {})[d.isoformat()] = {
        "fetched_at": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        "adjusted": False}


def prune_cache(log: dict) -> None:
    """保持期間を超えた古いファイルを削除（Git からも消える）。取得記録からも外す。"""
    for f in sorted(CACHE_DIR.glob("????-??-??.parquet"))[:-CACHE_KEEP]:
        f.unlink()
        log.get("files", {}).pop(f.stem, None)


def update_cache(cache: pd.DataFrame, log: dict) -> pd.DataFrame:
    """今日から遡って未取得の日を取りに行く。初回は BACKFILL_DAYS 分。"""
    have = set(pd.to_datetime(cache["date"]).dt.date) if len(cache) else set()
    now = datetime.now(timezone.utc)
    # 米国市場の引けは 20:00 UTC（夏時間）/ 21:00 UTC（冬時間）。
    # 21時台以降に実行されていれば、その日の米国セッションは終わっている。
    latest = now.date() if now.hour >= 21 else now.date() - timedelta(days=1)
    while latest.weekday() >= 5:      # 土日は直前の平日まで戻す
        latest -= timedelta(days=1)
    n_days = BACKFILL_DAYS if not have else 7  # 通常運転は直近7日を見て抜けを埋める
    want = []
    d = latest
    while len(want) < n_days and d > latest - timedelta(days=int(n_days * 1.6) + 10):
        if d.weekday() < 5 and d not in have:
            want.append(d)
        d -= timedelta(days=1)
    want.sort()
    frames = [cache] if len(cache) else []
    for i, d in enumerate(want):
        print(f"[polygon] {d} ({i+1}/{len(want)})", flush=True)
        try:
            df = polygon_grouped(d)
        except NotYetPublished:
            # 直近営業日は無料枠への配信が遅れる。次の実行で取り直すのでここでは落とさない。
            # 確定済みの過去日が 403 の場合はキー／プランの異常なので落とす。
            if d < latest - timedelta(days=3):
                raise
            print(f"[polygon] {d} は未配信のためスキップ", flush=True)
            continue
        if df is not None:
            save_day(df, d, log)
            frames.append(df[df["close"] * df["volume"] >= MIN_DV])
    prune_cache(log)
    if not frames:
        return cache
    cache = pd.concat(frames, ignore_index=True)
    cache["date"] = pd.to_datetime(cache["date"])
    cache = cache.drop_duplicates(["symbol", "date"]).sort_values(["symbol", "date"])
    # 保持期間から外れた日（prune でファイルと取得記録から消えた日）はメモリ上からも外す。
    # 取得記録がない日を分割の調整や安全装置の対象にしないため
    keep = sorted(cache["date"].unique())[-CACHE_KEEP:]
    return cache[cache["date"].isin(keep)]


# ---------------------------------------------------------------- Compute ---
# 社名末尾の証券種別（"Class A Common Stock" "Ordinary Shares (Ireland)" "Common Stock Class A" など）
SECURITY_SUFFIX = re.compile(
    r"\s+(?:Class [A-Z]\s+)?"
    r"(?:Common Stock|Capital Stock|Common Shares|Ordinary Shares|Subordinate Voting Shares"
    r"|New York Registry Shares|American Depositary Shares)"
    r"(?:\s+Class [A-Z])?(?:\s+\([^)]*\))?$",
    re.IGNORECASE)


def clean_name(name: str) -> str:
    """表示用の社名。証券種別の末尾を落とす（(The) や (REIT) など社名側の括弧は残す）。"""
    s = str(name).strip()
    out = SECURITY_SUFFIX.sub("", s).strip()
    return out or s


def percentile_rank(s: pd.Series) -> pd.Series:
    return (s.rank(pct=True) * 98 + 1).round().clip(1, 99)


def add_new_listings(universe: pd.DataFrame, first: pd.Series, dv5: pd.Series,
                     dates: list, day_n: pd.Series) -> pd.DataFrame:
    """銘柄一覧にまだ載っていない上場直後の銘柄を補う。
    キャッシュに直近 NEW_LOOKBACK 営業日以内に初めて出てきて、売買代金5日平均が上位150の境目以上のものを候補にし、
    Polygon の銘柄情報で普通株（type CS）か ADR（ADRC）と確かめられたものだけ加える。
    セクター・業種は未分類（必要なら theme_overrides で上書き）。時価総額が取れなければ NaN（規模は「新規」）。"""
    have = set(universe["symbol"])
    recent = first[first >= dates[-NEW_LOOKBACK]].index
    cand = dv5[[s for s in recent if s not in have]].sort_values(ascending=False)
    cutoff = dv5.reindex(universe["symbol"]).dropna().nlargest(TOP_N).min()
    cand = [s for s, v in cand.items() if v >= cutoff][:MAX_LOOKUP]
    added = []
    for s in cand:
        info = polygon_ticker(s)
        if info is None:
            continue
        mc = info.get("market_cap")
        print(f"[polygon] 銘柄情報 {s}: type={info.get('type')} name={info.get('name')!r} "
              f"market_cap={mc} list_date={info.get('list_date')}", flush=True)
        if info.get("type") not in ADD_TYPES:
            continue
        added.append({"symbol": s, "name": info.get("name") or s,
                      "mcap": float(mc) if mc else np.nan,
                      "sector": "Unclassified", "industry": "Unclassified", "added": True})
    if added:
        print(f"[new] 銘柄一覧にない新規上場を追加: {', '.join(a['symbol'] for a in added)}", flush=True)
        for a in added:
            n = day_n.get(a["symbol"])
            if pd.notna(n) and n > NEW_WARN_DAYS:
                # ::warning:: は Actions の Annotations にも出る
                print(f"::warning::{a['symbol']} は上場{int(n)}営業日目でも銘柄一覧に載っていません"
                      f"（補完は初出から{NEW_LOOKBACK}営業日まで。過ぎると圏外になります）", flush=True)
        universe = pd.concat([universe, pd.DataFrame(added)], ignore_index=True)
    return universe


def apply_ticker_changes(cache: pd.DataFrame) -> pd.DataFrame:
    """変更日より前の旧ティッカーの行を新ティッカーに書き換える。
    変更日より前に新ティッカー名で残っている行（同じ記号の別銘柄など）は落として重複させない。"""
    cache = cache.reset_index(drop=True)
    for new, (old, since) in TICKER_CHANGES.items():
        before = pd.to_datetime(cache["date"]) < pd.Timestamp(since)
        cache = cache[~((cache["symbol"] == new) & before)].reset_index(drop=True)
        before = pd.to_datetime(cache["date"]) < pd.Timestamp(since)
        cache.loc[(cache["symbol"] == old) & before, "symbol"] = new
    return cache


def compute(universe: pd.DataFrame, cache: pd.DataFrame) -> dict:
    cache = apply_ticker_changes(cache)
    dates = sorted(cache["date"].unique())
    if len(dates) < 6:
        sys.exit("日足キャッシュが不足しています。BACKFILL_DAYS を指定して初回取得してください。")
    asof = pd.Timestamp(dates[-1])
    prev = pd.Timestamp(dates[-2])

    close = cache.pivot(index="date", columns="symbol", values="close").sort_index()
    vol = cache.pivot(index="date", columns="symbol", values="volume").sort_index()
    opn = cache.pivot(index="date", columns="symbol", values="open").sort_index()
    dollar = (close * vol)
    # 5日平均は直近5営業日の合計 ÷ 5（取引のない日・キャッシュにない日は0）。上場直後は日割りで小さく出る
    dv5 = dollar.tail(5).fillna(0).sum() / 5
    first = close.apply(lambda s: s.first_valid_index())
    ntrade = close.notna().sum()  # キャッシュ内の取引日数（売買代金 $1M 未満の日は数えない）
    # 上場N日目: キャッシュの初日より後に初めて出てきた銘柄の、初出からの営業日数（初出日=1日目）
    date_pos = {d: i for i, d in enumerate(close.index)}
    day_n = first.map(lambda d: len(close.index) - date_pos[d] if d in date_pos else np.nan)
    day_n = day_n.where(first > close.index[0])

    universe = add_new_listings(universe, first, dv5, list(close.index), day_n)

    # 終値の欠けは直近 PRICE_FILL_DAYS 営業日以内の終値で補う（初出より前は補わない）。
    # RS のリターンと前日終値はこの補った終値で計算する
    px = close.ffill(limit=PRICE_FILL_DAYS)

    last = pd.DataFrame({
        "close": close.loc[asof],
        "open": opn.loc[asof],
        "prev_close": px.loc[prev],
        "volume": vol.loc[asof],
        "dv5": dv5,
        # RelVol の分母は当日を含まない直前63営業日の平均出来高
        "vol63": vol.iloc[-64:-1].mean(),
        "ntrade": ntrade,
        "day_n": day_n,
    })
    last.index.name = "symbol"
    last = last.reset_index()

    # RS Rating（IBD近似: 3ヶ月に2倍の重み）
    def ret(n):
        if len(px) > n:
            return px.iloc[-1] / px.iloc[-1 - n] - 1
        return pd.Series(np.nan, index=px.columns)
    rets = {n: ret(n) for n in RS_WEIGHTS}
    rs_raw = sum(w * rets[n] for n, w in RS_WEIGHTS.items())
    rs_ok = len(px) > 252
    # 上場1年未満（初出が12ヶ月前より後）の銘柄は、存在する期間の重みを合計1に配分し直した参考値
    # （3ヶ月分もない銘柄は出さない）。データの欠けで12ヶ月前が無いだけの銘柄は対象外
    young = px.apply(lambda s: s.first_valid_index()) > px.index[-1 - 252] if rs_ok else pd.Series(False, index=px.columns)
    avail = {n: rets[n].notna() & young for n in RS_WEIGHTS}
    wsum = sum(w * avail[n] for n, w in RS_WEIGHTS.items())
    rs_young = sum(w * rets[n].where(avail[n], 0) for n, w in RS_WEIGHTS.items()) / wsum.where(wsum > 0)
    rs_young = rs_young.where(avail[63])

    df = universe.merge(last, on="symbol", how="inner")
    # 前日終値がない銘柄（上場初日など）も残す。前日比は出さない
    df = df.dropna(subset=["close", "dv5"])
    df["rs_raw"] = df["symbol"].map(rs_raw)
    df["rs"] = percentile_rank(df["rs_raw"]) if rs_ok else np.nan
    # 参考値は12ヶ月そろった銘柄の分布に当てはめて順位化する（既存銘柄の RS は変えない）
    df["rs_ref"] = False
    if rs_ok:
        full = np.sort(df["rs_raw"].dropna().to_numpy())
        ry = df["symbol"].map(rs_young)
        m = df["rs"].isna() & ry.notna()
        if len(full) and m.any():
            pct = np.searchsorted(full, ry[m].to_numpy(), side="right") / len(full)
            df.loc[m, "rs"] = np.clip(np.round(pct * 98 + 1), 1, 99)
            df.loc[m, "rs_ref"] = True

    # 規模 = 時価総額順位
    # 時価総額が取れない新規上場は「新規」(ipo)
    mcap_rank = df["mcap"].rank(ascending=False, method="first")
    # ADR で Polygon の値がまだ取れていない銘柄は「—」(na)。新規上場ではないので ipo と分ける
    pending = df["mcap_pending"].fillna(False).astype(bool) if "mcap_pending" in df else False
    df["size"] = np.select([mcap_rank.isna() & pending, mcap_rank.isna(), mcap_rank <= LARGE_CUT, mcap_rank <= MID_CUT],
                           ["na", "ipo", "large", "mid"], "small")

    df["chg"] = (df["close"] / df["prev_close"] - 1) * 100
    df["relvol"] = (df["volume"] / df["vol63"]).where(df["ntrade"] >= RELVOL_MIN_DAYS)

    # 日本語分類（原分類 + テーマ反映）
    for kind in ("sector", "industry"):
        missing = df.loc[~df[kind].isin(MAP_JA[kind].keys()), kind].value_counts()
        if len(missing):
            print(f"[industry_ja] 訳のない{'セクター' if kind == 'sector' else '業種'} {len(missing)}件:", flush=True)
            for name, n in missing.items():
                print(f"  {n:4d}銘柄  {name}", flush=True)
    df["sector_ja"] = df["sector"].map(lambda s: MAP_JA["sector"].get(s, s))
    df["industry_ja"] = df["industry"].map(lambda s: MAP_JA["industry"].get(s, s))
    df["theme_ja"] = df.apply(
        lambda r: THEME.get(r["symbol"], {}).get("industry", r["industry_ja"]), axis=1)
    df["theme_sector_ja"] = df.apply(
        lambda r: THEME.get(r["symbol"], {}).get("sector", r["sector_ja"]), axis=1)

    # 業種RS = 業種内の中央値RSを業種間でパーセンタイル化。原分類（ind_rs、SIC から Nasdaq 式に変換）とテーマ反映（theme_ind_rs）の2通り。
    # 未分類は母集団から外し、RS のある構成銘柄が IND_RS_MIN_N 未満の業種は出さない
    unclassified = {"Unclassified", MAP_JA["industry"].get("Unclassified", "Unclassified")}

    def group_rs(col: str) -> pd.Series:
        base = df[df["rs_raw"].notna() & ~df[col].isin(unclassified)]
        g = base.groupby(col)["rs_raw"]
        med = g.median()[g.size() >= IND_RS_MIN_N]
        return df[col].map(percentile_rank(med))
    df["ind_rs"] = group_rs("industry") if rs_ok else np.nan
    df["theme_ind_rs"] = group_rs("theme_ja") if rs_ok else np.nan

    top =df.sort_values("dv5", ascending=False).head(TOP_N).reset_index(drop=True)

    def f(x, nd=2):
        return None if pd.isna(x) else round(float(x), nd)

    rows = []
    for i, r in top.iterrows():
        rows.append({
            "rank": i + 1, "ticker": r["symbol"], "name": clean_name(r["name"]), "size": r["size"],
            "dv5": f(r["dv5"], 0), "price": f(r["close"]), "open": f(r["open"]),
            "volume": int(r["volume"]),
            "chg": f(r["chg"]), "mcap": f(r["mcap"], 0), "relvol": f(r["relvol"], 1),
            "rs": None if pd.isna(r["rs"]) else int(r["rs"]),
            **({"rs_ref": True} if r["rs_ref"] else {}),
            **({"day": int(r["day_n"])} if r["day_n"] < NEW_DAYS else {}),
            "ind_rs": None if pd.isna(r["ind_rs"]) else int(r["ind_rs"]),
            "theme_ind_rs": None if pd.isna(r["theme_ind_rs"]) else int(r["theme_ind_rs"]),
            "sector": r["sector_ja"], "industry": r["industry_ja"],
            "theme_sector": r["theme_sector_ja"], "theme_industry": r["theme_ja"],
            "sector_en": r["sector"], "industry_en": r["industry"],
        })

    return {
        "date": asof.strftime("%Y-%m-%d"),
        "generated": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "universe_count": int(len(df)),
        "rs_available": bool(rs_ok),
        "cuts": {"large": LARGE_CUT, "mid": MID_CUT},
        "rows": rows,
    }


# ---------------------------------------------------------------- Main ------
def dry_run_report(universe, cache, adj, splits, rep, watch) -> None:
    """dry_run 用: 分割一覧・調整対象・調整前後の値（前日比・RS・RelVol）をログに出す。"""
    start = cache["date"].min().date().isoformat()
    print(f"[dry_run] 分割一覧（キャッシュ期間 {start} 以降）全 {len(splits)}件", flush=True)
    for x in [x for x in splits if x["ticker"] == "SNDK"] or [{"ticker": "SNDK", "execution_date": "なし"}]:
        print(f"[dry_run] SNDK の分割: {json.dumps(x, ensure_ascii=False)}", flush=True)
    cached = set(cache["symbol"])
    print("[dry_run] 母集団の銘柄の分割（実施日・銘柄・比 split_to/split_from・キャッシュにあるか）:", flush=True)
    for x in splits:
        if x["ticker"] in watch:
            print(f"  {x['execution_date']}  {x['ticker']:6s} {x['split_to']}/{x['split_from']}"
                  f"  {'キャッシュあり' if x['ticker'] in cached else 'キャッシュなし'}", flush=True)
    before = compute(universe, cache)
    after = compute(universe, adj)
    b = {r["ticker"]: r for r in before["rows"]}
    a = {r["ticker"]: r for r in after["rows"]}
    touched = {x["ticker"] for x in rep["applied"]}
    print(f"[dry_run] {after['date']} の上位150で、調整の対象になった銘柄の調整前 → 調整後:", flush=True)
    for t in sorted(touched & (set(a) | set(b))):
        o, n = b.get(t, {}), a.get(t, {})
        print(f"  {t:6s} 順位 {o.get('rank')}→{n.get('rank')}  前日比 {o.get('chg')}→{n.get('chg')}  "
              f"RS {o.get('rs')}→{n.get('rs')}  RelVol {o.get('relvol')}→{n.get('relvol')}", flush=True)
    moved = [t for t in set(a) & set(b) if t not in touched and a[t]["rs"] != b[t]["rs"]]
    print(f"[dry_run] 上位150の入れ替わり: 入 {sorted(set(a) - set(b))} 出 {sorted(set(b) - set(a))}  "
          f"調整対象外で RS が変わった銘柄 {len(moved)}件（母集団の分布が変わるため）", flush=True)
    print(f"[dry_run] 安全装置の警告 {len(rep['warnings'])}件。JSON・キャッシュ・取得記録・分割一覧は書き換えていません", flush=True)


def compare_with_json(universe, adj) -> None:
    """dry_run 用: 新しい銘柄一覧で計算した上位150を、同じ日の公開済み JSON（Nasdaq 版）と突き合わせる。"""
    new = compute(universe, adj)
    f = OUT_DIR / f"{new['date']}.json"
    if not f.exists():
        print(f"[cmp] {new['date']} の JSON がないので突き合わせは省略", flush=True)
        return
    old = {r["ticker"]: r for r in json.loads(f.read_text(encoding="utf-8"))["rows"]}
    nw = {r["ticker"]: r for r in new["rows"]}
    src = universe.set_index("symbol")["shares_src"]
    print(f"[cmp] {new['date']} 上位150の突き合わせ（旧=公開済み JSON、新=SEC 版）", flush=True)
    print(f"[cmp] 入れ替わり: 新だけ {sorted(set(nw) - set(old))}  旧だけ {sorted(set(old) - set(nw))}", flush=True)
    both = sorted(set(nw) & set(old), key=lambda t: nw[t]["rank"])
    buckets, lines = {}, []
    for t in both:
        o, n = old[t], nw[t]
        if o.get("mcap") and n.get("mcap"):
            q = n["mcap"] / o["mcap"]
            b = "±5%" if abs(q - 1) < .05 else "±20%" if abs(q - 1) < .2 else "大きくずれ"
        else:
            q, b = None, "取れない"
        buckets[b] = buckets.get(b, 0) + 1
        diff = []
        if b != "±5%":
            diff.append(f"時価総額 {o.get('mcap', 0) / 1e9:.0f}B→{(n.get('mcap') or 0) / 1e9:.0f}B"
                        f"（{q:.2f}倍、{src.get(t)}）" if q else f"時価総額 取れない（{src.get(t)}）")
        if o["size"] != n["size"]:
            diff.append(f"規模 {o['size']}→{n['size']}")
        if (o["sector"], o["industry"]) != (n["sector"], n["industry"]):
            diff.append(f"業種 {o['sector']}/{o['industry']}→{n['sector']}/{n['industry']}")
        if (o.get("theme_sector"), o.get("theme_industry")) != (n.get("theme_sector"), n.get("theme_industry")):
            diff.append(f"テーマ {o.get('theme_industry')}→{n.get('theme_industry')}")
        if diff:
            lines.append(f"  {t:6s} " + " / ".join(diff))
    print(f"[cmp] 時価総額: {buckets}  規模が変わった {sum(old[t]['size'] != nw[t]['size'] for t in both)}件  "
          f"業種が変わった {sum((old[t]['sector'], old[t]['industry']) != (nw[t]['sector'], nw[t]['industry']) for t in both)}件",
          flush=True)
    for x in lines:
        print(x, flush=True)
    print(f"[cmp] 母集団 旧 {json.loads(f.read_text(encoding='utf-8'))['universe_count']} → 新 {new['universe_count']}", flush=True)


def main():
    if not POLYGON_KEY:
        sys.exit("POLYGON_API_KEY が未設定です")
    # 日足の取得・保存は銘柄一覧より先に行う。一覧が作れない日も日足だけは毎日キャッシュに残す
    log = load_fetch_log()
    # dry_run では日足を取りに行かない（キャッシュも取得記録も書き換えない）
    cache = load_cache() if DRY_RUN else update_cache(load_cache(), log)
    if not DRY_RUN:
        save_fetch_log(log)  # 新しく保存した日足の取得記録を、一覧の取得より前に残す
    cache["date"] = pd.to_datetime(cache["date"])
    print(f"[cache] {cache['date'].nunique()} trading days cached", flush=True)
    if DRY_RUN and DRY_ASOF:
        cache = cache[cache["date"] <= pd.Timestamp(DRY_ASOF)]
        print(f"[dry_run] {DRY_ASOF} までの日足で計算します", flush=True)
    asof = cache["date"].max()
    splits = load_splits(cache["date"].min().date(), persist=not DRY_RUN)

    print("[sec] 銘柄一覧を作ります", flush=True)
    try:
        universe = fetch_universe(cache, _clean_splits(splits))
    except RuntimeError as e:
        # 一覧も代用の一覧もない: 日足は保存済みなのでキャッシュだけコミットさせ、JSON の生成と公開はしない
        print(f"::error::{e}  日足のキャッシュだけ保存して終了します（JSON の生成と公開はしません）", flush=True)
        if os.environ.get("GITHUB_OUTPUT") and not DRY_RUN:
            with open(os.environ["GITHUB_OUTPUT"], "a") as f:
                f.write("cache_only=true\n")
        sys.exit(1)
    print(f"[sec] {len(universe)} common stocks", flush=True)
    watch = set(universe["symbol"]) | {old for old, _ in TICKER_CHANGES.values()}
    adj, rep = adjust_splits(cache, splits, log, asof, watch)
    in_univ = [a for a in rep["applied"] if a["ticker"] in watch]
    print(f"[split] 調整した分割 {len(rep['applied'])}件（うち母集団の銘柄 {len(in_univ)}件）", flush=True)
    for a in in_univ:
        print(f"  {a['ticker']:6s} 実施日 {a['date']}  比 {a['ratio']:g}  "
              f"調整した行 {a['rows']}（{a['from']}〜{a['to']}）", flush=True)
    for key, b in rep["boundary"]:
        print(f"[split] 境目の判定 {key}: {b['status']}  {json.dumps(b, ensure_ascii=False)}", flush=True)
    for t, ds, keep in rep.get("deduped", []):
        print(f"[split] 重複をまとめた {t}: {', '.join(ds)} → {keep}", flush=True)
    for key, why in rep["ignored"]:
        print(f"[split] 無視 {key}: {why}", flush=True)

    if DRY_RUN:
        dry_run_report(universe, cache, adj, splits, rep, watch)
        compare_with_json(universe, adj)
        return
    save_fetch_log(log)  # 新しく取ったファイルの記録と、境目の判定結果を残す
    result = compute(universe, adj)

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    (OUT_DIR / f"{result['date']}.json").write_text(
        json.dumps(result, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    dates = sorted((p.stem for p in OUT_DIR.glob("????-??-??.json")), reverse=True)
    (OUT_DIR / "index.json").write_text(json.dumps({"dates": dates}), encoding="utf-8")
    print(f"[done] {result['date']}  top={len(result['rows'])}  rs={result['rs_available']}")


if __name__ == "__main__":
    main()
