# price fixtures

Recorded source responses used by the parser (Seam 3) and pipeline (Seam 2) tests.
No test hits the live network.

| File | Provenance |
| --- | --- |
| `twse_mi_index_20260807.json` | **Real recording.** `GET https://www.twse.com.tw/rwd/zh/afterTrading/MI_INDEX?date=20260807&type=ALLBUT0999&response=json`, recorded 2026-08-11. Unmodified. |
| `twse_mi_index_20260807_malformed.json` | Derived from the real recording: the quotes table's `收盤價` column renamed to `收盤`, simulating a silent source format change. Parsers must fail loudly on it. |
| `twse_mi_index_20260807_tiny.json` | Derived from the real recording: quotes table truncated to 3 rows, the first renamed to poison Stock ID `9998`. Parses cleanly but must trip the row-count Invariant; `9998` lets tests prove Quarantined rows never reach published frames. |
| `tpex_daily_quotes_20260807.json` | **Cut down from a real recording.** `GET https://www.tpex.org.tw/www/zh-tw/afterTrading/dailyQuotes?date=2026/08/07&response=json`, recorded 2026-12-21 with Python `requests` (curl and browsers from this network get Cloudflare 403). All 1,012 securities are kept as served, plus the first 20 of the 9,264 warrants, which the parser must leave out. 成交股數 counts 零股 and 盤後定價 trades. |
| `tpex_daily_quotes_20150105.json` | **Cut down from a real recording** the same way, for 2015-01-05: no 最後買量 / 最後賣量 columns (TPEx printed them from 2020-04-29), and two 管理股票 in the second table. |

TPEx also has a shorter page, `afterTrading/otc` (上櫃股票每日收盤行情(不含定價)), which twlab read until
2026-12-21. Its 成交股數 and 成交金額 leave out 零股 and 盤後定價 trades, so 上櫃 volume was not comparable
with 上市: on 2026-12-18 it was lower for 958 of 1,024 securities, by 1.3% at the median.

Golden values asserted in tests (e.g. TSMC `2330` close `2370.00`, 中美晶 `5483` close
`168.50` on 2026-08-07) come from the real recordings.
