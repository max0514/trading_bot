# margin_transactions fixtures

Recorded source responses. No test hits the live network. All four files are
**real recordings** made 2026-12-20 with the twlab User-Agent, re-serialized
without whitespace and otherwise unmodified.

| File | Provenance |
| --- | --- |
| `twse_mi_margn_20261218.json` | `GET https://www.twse.com.tw/rwd/zh/marginTrading/MI_MARGN?date=20261218&selectType=ALL&response=json`. The per-security table prints 買進, 賣出, 前日餘額, 今日餘額 twice (融資, then 融券) under identical names, so it is read by position against a pinned header. |
| `twse_mi_margn_20090105.json` | The same page for 2009-01-05, the first day of the Backfill. Same layout. |
| `tpex_margin_balance_20261218.json` | `GET https://www.tpex.org.tw/www/zh-tw/margin/balance?date=2026/12/18&response=json`. Column names are unique, so it is read by name. Prints 資使用率(%) and 券使用率(%), which TWSE does not. |
| `tpex_margin_balance_20090105.json` | The same page for 2009-01-05. |

Both exchanges answer a day they have not published yet exactly like a holiday,
which is why the Cadence asks one day later.
