# 大商いスクリーナー

米国株の売買代金（株価×出来高）5日平均 上位150 を 火〜土 15:00 JST に自動更新し、GitHub Pages で公開します。

## データ元
| 何を | どこから |
|---|---|
| 日足（終値・出来高・始値）、株式分割の一覧 | Polygon（無料枠、grouped daily は分割未調整で取得し、分割は自前で調整） |
| 銘柄一覧（上場市場・ティッカー） | SEC EDGAR `company_tickers_exchange.json` |
| 普通株 / ADR の判定、社名 | Polygon の銘柄一覧（type が CS・ADRC のもの。ETF・優先株・ワラントなどは除外） |
| 業種・セクター | SEC submissions の SIC コードを `scripts/sic_map.json` で Nasdaq 式の業種名に変換 |
| 時価総額 | 株式数 × 終値。株式数は SEC XBRL の表紙の発行済株式数（dei）を優先し、取れない銘柄と ADR は Polygon の weighted_shares_outstanding |

**Nasdaq から移った経緯:** 2026-12-17 まで銘柄一覧・時価総額・業種は Nasdaq screener の API から取っていましたが、
同日以降プログラムからのアクセスが遮断されたため、2026-12-18 に SEC と Polygon に切り替えました。
画面の「原分類」は、切り替えの前後で表示が変わらないよう Nasdaq 式の業種名に合わせています
（過去の上位150に出た銘柄は Nasdaq が付けていた業種にティッカーで固定）。

## 構成
```
.github/workflows/screen.yml   火〜土 06:00 UTC（=15:00 JST）に cron-job.org から起動（保険で 09:17 UTC の schedule も）
scripts/screen.py              データ取得・計算・JSON出力
scripts/sic_map.json           SEC の SIC コード → 業種・セクター（過去の上位150はティッカーで固定）
scripts/industry_ja.json       業種（Nasdaq 式の英語名）→ 日本語 の対応表
scripts/theme_overrides.json   ティッカー単位の「テーマ反映」上書き（ASML→半導体製造装置 など）
scripts/sec_overrides.json     時価総額の手直し（ADR の比率、Polygon の値を使う銘柄）
scripts/schedule_report.py     schedule 起動の遅れを集計（手元で実行: python scripts/schedule_report.py --since YYYY-MM-DD）
docs/index.html                フロントエンド（静的・JSONを読むだけ）
docs/data/YYYY-MM-DD.json      日次結果（履歴として蓄積）
cache/daily/YYYY-MM-DD.parquet 日足キャッシュ（1日1ファイル・RS計算用。取得記録は cache/fetch_log.json）
cache/splits.json              Polygon の分割一覧（cache/splits_ignore.json で誤った記録を無視できる）
cache/sec_ref.json             SEC の上場銘柄一覧・SIC・株式数、Polygon の型・株式数の控え（少しずつ更新）
cache/universe.parquet         最後に作れた銘柄一覧（作れない日の最後の代用）
```

## Secrets（Settings → Secrets and variables → Actions）
| 名前 | 用途 |
|---|---|
| `POLYGON_API_KEY` | Polygon の API キー。日足・分割一覧・銘柄の型・株式数の取得 |
| `SEC_USER_AGENT` | SEC へのアクセスに付ける User-Agent（例: `アプリ名 連絡先メール`）。SEC は連絡先入りを求めるため、公開リポジトリに載せないよう Secrets に置く |

cron-job.org が `workflow_dispatch` の起動に使っている GitHub のトークンの期限は **2027-09-22** です。
失効すると 15:00 JST の更新が止まり、18:17 JST の保険だけが動きます。期限前に作り直して cron-job.org に設定し直してください。

## 実行時刻
- メイン: cron-job.org から `workflow_dispatch` を **火〜土 15:00 JST（06:00 UTC）** に起動。実測で遅れは1分未満
- 保険: `screen.yml` の schedule で **火〜土 18:17 JST（09:17 UTC）**。cron-job.org が止まった日の取り直し用（GitHub の schedule は1〜5時間遅れることがあり、起動しない日もある）
- どちらも「前営業日」を取ります。Polygon 無料枠は米東部の日付が変わる頃（夏時間で 04:00 UTC 前後）まで当日分を配信しないため、それより前に走らせても新しい日はありません

## 手動実行の入力（Actions → daily-screen → Run workflow）
- `fill_limit`: Polygon で株式数を埋める件数の上限。空なら1回40件（1分5回の制限で約8分）。
  **大量に埋め直したいときだけ**増やします（例: 銘柄一覧の作り直し直後に 260。12.5秒に1件なので 260件で約54分。ADR は SEC の取得と並行して埋める）。
  ワークフローの上限は100分です
- `dry_run`: 何も書き換えずにログだけ出す確認用。`asof`（YYYY-MM-DD）を併せて指定すると、その日までの日足で計算し、公開済みのその日の JSON と上位150を突き合わせる
- `backfill_days`: 初回のみ。過去何営業日分の日足をまとめて取るか

## 取れなかったときの動き
- **日足（Polygon）:** 前営業日分がまだ配信されていなければその日は見送り、次の回に取り直します
- **銘柄一覧が作れない日:** 日足を保存したうえで、次の控えで代用し `::warning::` を出します。控えが **14日** より古ければ失敗させます
  - SEC の上場銘柄一覧 → `cache/sec_ref.json` の控え
  - SEC の SIC・株式数（submissions・companyfacts・frames） → 控えのまま使い、次の回に取り直す（5回続けて届かなければ、その回は SEC に行かない）
  - Polygon の型一覧 → 控え
  - それでも作れなければ `cache/universe.parquet`（最後に作れた一覧）
- 一覧も代用もない日は、日足のキャッシュだけコミットして失敗で終わります（JSON の生成と公開はしない。失敗メールが届きます）

## 手直しのファイル
- `scripts/sec_overrides.json`
  - `adr_ratio`: SEC の株式数（普通株の数）を ADR 1株あたりに直す比率（TSM 5、PDD 4、SHEL 2）。ほかの ADR は Polygon の値を使うので不要
  - `use_polygon`: SEC の株式数を使わず Polygon の値を使う銘柄。**KMB** は Kenvue 買収で株数が増えたのに SEC の表紙の株式数が 10-29 時点のままなので入れています。**2月頃の 10-K で SEC の株式数が更新されたら外してかまいません**
- `scripts/sic_map.json`: SIC コードの業種の割り当て（`sic`）と、ティッカーでの固定（`tickers`）
- `scripts/theme_overrides.json`: テーマ反映で業種を上書きする銘柄
- `cache/splits_ignore.json`: 実際には行われていない分割の記録（LAB 2026-12-07 など）を無視させる

## セットアップ（初回のみ）
1. このフォルダを GitHub の新規リポジトリに push する
2. https://polygon.io で無料アカウントを作り、API キーを取得
3. 上の Secrets を2つ登録する
4. Settings → Pages → Source を **GitHub Actions** にする
5. Actions タブ → `daily-screen` → Run workflow → `backfill_days` に **270**、`fill_limit` に **260** を入れて実行
   （日足は無料枠5リクエスト/分のため約55分、SEC の全社分は約30分。合わせて100分を超える場合は2回に分ける）
6. 完了後 `https://<ユーザー名>.github.io/<リポジトリ名>/` で表示

## ローカルで試す
```
pip install -r requirements.txt
POLYGON_API_KEY=xxx SEC_USER_AGENT="アプリ名 連絡先" BACKFILL_DAYS=10 python scripts/screen.py   # RSなしで動作確認
cd docs && python -m http.server 8000                                                        # http://localhost:8000
```

## 指標の定義
- 売買代金5日平均: 直近5営業日の 終値×出来高 の合計 ÷ 5（取引のない日は0）
- 規模: 母集団を時価総額で順位付け。大型=1〜150位、中型=151〜750位、小型=751位以下（`LARGE_CUT` / `MID_CUT`）。
  時価総額が取れない上場直後は「新規」、Polygon の値を取得中の ADR は「—」
- 騰落: 当日終値 vs 前日終値
- RelVol: 当日出来高 ÷ 前日までの63営業日の平均出来高（取引20日未満は「—」）
- RS Rating: 3ヶ月リターン×0.4 + 6ヶ月×0.2 + 9ヶ月×0.2 + 12ヶ月×0.2 を全銘柄でパーセンタイル化（1〜99）
- 業種RS: 業種ごとの RS 中央値を業種間でパーセンタイル化（原分類とテーマ反映の2通り、3銘柄未満の業種は出さない）

## 無料枠の使用量
- GitHub Actions: 通常運転は1回あたり約10分（SEC の一巡分と Polygon の補完40件）。public リポジトリは無制限
- リポジトリ容量: 日足キャッシュは1日1ファイル（約180KB、既存ファイルは書き換えない）。保持期間（`CACHE_KEEP=300`）を超えた分は自動削除。`cache/sec_ref.json` は1件1行で、毎日の差分は更新した行だけ
- GitHub Pages: 日次JSONは1日約60KB
- Polygon 無料枠: 5リクエスト/分（すべての呼び出しを12.5秒間隔で）。SEC: 1秒10回まで

## 注意
- 市場データの正確性は保証されません。投資助言ではありません
