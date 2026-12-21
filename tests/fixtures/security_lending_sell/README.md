# security_lending_sell fixtures

Recorded source responses. No test hits the live network. All three files are
**real recordings** made 2026-12-20 with the twlab User-Agent, re-serialized
without whitespace and otherwise unmodified.

| File | Provenance |
| --- | --- |
| `twse_twt93u_20261218.json` | `GET https://www.twse.com.tw/rwd/zh/marginTrading/TWT93U?date=20261218&response=json`. Two blocks under repeated names: 融券 first, 借券賣出 second. Figures are in 股. |
| `twse_twt93u_20110317.json` | The same page in its older 14-column layout (used until 2012-03-16): 借券賣出 has 庫存異動, a signed net change, instead of a separate 還券. |
| `tpex_margin_sbl_20261218.json` | `GET https://www.tpex.org.tw/www/zh-tw/margin/sbl?date=2026/12/18&response=json`. TPEx has this report from 2012-10-02. |

The 融券 block of both pages is also what the Witness compares
`margin_transactions:融券今日餘額` with.
