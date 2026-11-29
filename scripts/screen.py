"""
大商いスクリーナー データ生成スクリプト

流れ:
  1. Nasdaq screener から全米上場「普通株」の一覧（時価総額・セクター・業種）を取得
  2. Polygon grouped daily で日足（終値・出来高）を取得し、cache/daily.parquet に差分追記
  3. 売買代金5日平均・規模区分・騰落・RelVol・RS Rating・業種RS を計算
     （Nasdaq 一覧にまだ載っていない上場直後の大商い銘柄は、Polygon の銘柄情報で普通株と確かめて補う）
  4. docs/data/YYYY-MM-DD.json と docs/data/index.json を書き出す

環境変数:
  POLYGON_API_KEY   必須
  BACKFILL_DAYS     初回のみ。過去N営業日をまとめて取得（RS計算には約270日必要）
                    無料枠は5リクエスト/分なので270日で約55分かかる
"""
from __future__ import annotations

import json
import os
import re
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import requests

ROOT = Path(__file__).resolve().parent.parent
CACHE_DIR = ROOT / "cache" / "daily"   # 日付ごとに1ファイル（追記のみ・上書きしない）
OUT_DIR = ROOT / "docs" / "data"
MAP_JA = json.loads((ROOT / "scripts" / "industry_ja.json").read_text(encoding="utf-8"))
THEME = json.loads((ROOT / "scripts" / "theme_overrides.json").read_text(encoding="utf-8"))

POLYGON_KEY = os.environ.get("POLYGON_API_KEY", "")
BACKFILL_DAYS = int(os.environ.get("BACKFILL_DAYS", "0") or 0)
TOP_N = 150
LARGE_CUT, MID_CUT = 150, 750  # 時価総額順位の区切り
RS_LOOKBACK = 252              # 12ヶ月
CACHE_KEEP = 300               # キャッシュに残す営業日数
POLYGON_SLEEP = 12.5           # 無料枠 5req/分 → 12秒間隔
MIN_DV = 1_000_000             # 売買代金がこれ未満の銘柄はキャッシュしない（容量削減）
NEW_DAYS = 5                   # 取引日がこれ未満なら「上場N日目」の印をつける
RELVOL_MIN_DAYS = 20           # 取引日がこれ未満なら RelVol は出さない（平均出来高が当てにならない）
MAX_LOOKUP = 5                 # 一覧にない新規上場の候補を銘柄情報 API で確かめる上限（無料枠 5req/分）
NEW_LOOKBACK = 20              # 初出が直近この営業日数以内なら補完の候補（Nasdaq 一覧への登録遅れに備える）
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


# ---------------------------------------------------------------- Nasdaq ----
def fetch_universe() -> pd.DataFrame:
    """全米上場株（普通株のみ）: symbol, name, mcap, sector, industry"""
    url = "https://api.nasdaq.com/api/screener/stocks"
    params = {"tableonly": "false", "limit": "25000", "download": "true"}
    headers = {
        "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/124 Safari/537.36",
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": "https://www.nasdaq.com/market-activity/stocks/screener",
    }
    r = requests.get(url, params=params, headers=headers, timeout=60)
    r.raise_for_status()
    rows = r.json()["data"]["rows"]
    df = pd.DataFrame(rows)
    df = df.rename(columns={"symbol": "symbol", "name": "name", "marketCap": "mcap",
                            "sector": "sector", "industry": "industry"})
    df["mcap"] = pd.to_numeric(df["mcap"].astype(str).str.replace(",", ""), errors="coerce")
    df = df.dropna(subset=["mcap"])
    df = df[df["mcap"] > 0]

    # 普通株以外（ワラント・ユニット・優先株・権利・社債・ETF など）を除外。
    # ADR（American Depositary Shares）は普通株相当として残す。優先株の預託証券は "Preferred" などで落ちる
    bad = r"(?i)\b(?:warrant|warrants|unit|units|preferred|pref\b|right|rights|notes|debenture|trust units|\bETF\b|fund\b)"
    df = df[~df["name"].astype(str).str.contains(bad, regex=True)]
    # 社名が "... Depositary Shares" だけの銘柄は優先株の預託証券（FCNCP・WAFDP など。"Preferred" を含まない）。
    # ADR は "American Depositary Shares" / "Global Depositary Shares" と書かれるので残る
    df = df[~df["name"].astype(str).str.contains(
        r"(?i)(?<!american )(?<!global )\bdepositary shares?\b", regex=True)]
    df = df[~df["symbol"].str.contains(r"[\^\+\=]", regex=True)]
    df = df[~df["symbol"].str.contains(r"/W$|/U$|/R$|/P|\.W$|\.U$|\.R$", regex=True)]
    df["symbol"] = df["symbol"].str.strip().str.replace("/", ".", regex=False)  # BRK/B -> BRK.B
    df = df.drop_duplicates("symbol")
    for c in ("sector", "industry"):
        # Nasdaq の分類名は前後に空白が付くことがある（" Medicinal Chemicals..." など）
        df[c] = df[c].fillna("").astype(str).str.strip().replace("", "Unclassified")
    return df[["symbol", "name", "mcap", "sector", "industry"]].reset_index(drop=True)


# ---------------------------------------------------------------- Polygon ---
class NotYetPublished(Exception):
    """無料枠ではまだ配信されていない日（直近営業日は確定が遅れる）。"""


def polygon_grouped(day: date) -> pd.DataFrame | None:
    url = f"https://api.polygon.io/v2/aggs/grouped/locale/us/market/stocks/{day.isoformat()}"
    for attempt in range(4):
        r = requests.get(url, params={"adjusted": "true", "apiKey": POLYGON_KEY}, timeout=60)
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


def load_cache() -> pd.DataFrame:
    files = sorted(CACHE_DIR.glob("????-??-??.parquet"))[-CACHE_KEEP:]
    if not files:
        return pd.DataFrame(columns=["symbol", "close", "volume", "open", "date"])
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)


def save_day(df: pd.DataFrame, d: date) -> None:
    """1営業日分を1ファイルに保存。既存ファイルは書き換えないので Git 履歴が膨らまない。"""
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    df = df[df["close"] * df["volume"] >= MIN_DV]          # 低流動性を捨てて容量削減
    df.to_parquet(CACHE_DIR / f"{d.isoformat()}.parquet", index=False, compression="zstd")


def prune_cache() -> None:
    """保持期間を超えた古いファイルを削除（Git からも消える）。"""
    for f in sorted(CACHE_DIR.glob("????-??-??.parquet"))[:-CACHE_KEEP]:
        f.unlink()


def update_cache(cache: pd.DataFrame) -> pd.DataFrame:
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
            save_day(df, d)
            frames.append(df[df["close"] * df["volume"] >= MIN_DV])
        if i < len(want) - 1:
            time.sleep(POLYGON_SLEEP)
    prune_cache()
    if not frames:
        return cache
    cache = pd.concat(frames, ignore_index=True)
    cache["date"] = pd.to_datetime(cache["date"])
    cache = cache.drop_duplicates(["symbol", "date"]).sort_values(["symbol", "date"])
    return cache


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
    """Nasdaq 一覧にまだ載っていない上場直後の銘柄を補う。
    キャッシュに直近 NEW_LOOKBACK 営業日以内に初めて出てきて、売買代金5日平均が上位150の境目以上のものを候補にし、
    Polygon の銘柄情報で普通株（type CS）か ADR（ADRC）と確かめられたものだけ加える。
    セクター・業種は未分類（必要なら theme_overrides で上書き）。時価総額が取れなければ NaN（規模は「新規」）。"""
    have = set(universe["symbol"])
    recent = first[first >= dates[-NEW_LOOKBACK]].index
    cand = dv5[[s for s in recent if s not in have]].sort_values(ascending=False)
    cutoff = dv5.reindex(universe["symbol"]).dropna().nlargest(TOP_N).min()
    cand = [s for s, v in cand.items() if v >= cutoff][:MAX_LOOKUP]
    added = []
    for i, s in enumerate(cand):
        if i:
            time.sleep(POLYGON_SLEEP)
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
        print(f"[new] Nasdaq 一覧にない新規上場を追加: {', '.join(a['symbol'] for a in added)}", flush=True)
        for a in added:
            n = day_n.get(a["symbol"])
            if pd.notna(n) and n > NEW_WARN_DAYS:
                # ::warning:: は Actions の Annotations にも出る
                print(f"::warning::{a['symbol']} は上場{int(n)}営業日目でも Nasdaq 一覧に載っていません"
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
    df["size"] = np.select([mcap_rank.isna(), mcap_rank <= LARGE_CUT, mcap_rank <= MID_CUT],
                           ["ipo", "large", "mid"], "small")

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

    # 業種RS = 業種内の中央値RSを業種間でパーセンタイル化。Nasdaq 原分類（ind_rs）とテーマ反映（theme_ind_rs）の2通り。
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
def main():
    if not POLYGON_KEY:
        sys.exit("POLYGON_API_KEY が未設定です")
    print("[nasdaq] fetching universe", flush=True)
    universe = fetch_universe()
    print(f"[nasdaq] {len(universe)} common stocks", flush=True)
    cache = update_cache(load_cache())
    print(f"[cache] {cache['date'].nunique()} trading days cached", flush=True)
    result = compute(universe, cache)

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    (OUT_DIR / f"{result['date']}.json").write_text(
        json.dumps(result, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    dates = sorted((p.stem for p in OUT_DIR.glob("????-??-??.json")), reverse=True)
    (OUT_DIR / "index.json").write_text(json.dumps({"dates": dates}), encoding="utf-8")
    print(f"[done] {result['date']}  top={len(result['rows'])}  rs={result['rs_available']}")


if __name__ == "__main__":
    main()
