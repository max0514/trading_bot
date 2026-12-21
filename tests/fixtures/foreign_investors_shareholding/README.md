# foreign_investors_shareholding fixtures

Recorded source responses. No test hits the live network. All three files are
**real recordings** made 2026-12-20 with the twlab User-Agent, re-serialized
without whitespace and otherwise unmodified.

| File | Provenance |
| --- | --- |
| `twse_mi_qfiis_20261218.json` | `GET https://www.twse.com.tw/rwd/zh/fund/MI_QFIIS?date=20261218&selectType=ALLBUT0999&response=json`. |
| `twse_mi_qfiis_20070423.json` | The same page for 2007-04-23, the first day of the Backfill, with the older 外資… column names (used until 2009-04-30) and no 陸資 column. |
| `tpex_insti_qfii_20261218.json` | `GET https://www.tpex.org.tw/www/zh-tw/insti/qfii?date=2026/12/18&response=json`. Ratios are printed with a `%` sign. TPEx has this report from 2007-05-02. |

A day TWSE has not published yet answers `查詢日期大於可查詢最大日期`; the test writes
that answer out by hand.
