# witness fixtures

The second official reports the Witness compares published data with. They are
never collected (ADR-0001); these recordings let the comparison run offline,
like every other test in this suite.

All files are **cut down from real recordings** made 2026-12-20/21 with the
twlab User-Agent. Only whole records were removed; every kept one is as served.

## Open-data API (newest day or month only), recorded for 2026-12-18

Kept: the records naming 2330, 2317, 1101, 0050, 6488, 5483 or 8069.

| File | URL |
| --- | --- |
| `twse_stock_day_all_…` | `https://openapi.twse.com.tw/v1/exchangeReport/STOCK_DAY_ALL` |
| `twse_bwibbu_all_…` | `https://openapi.twse.com.tw/v1/exchangeReport/BWIBBU_ALL` |
| `twse_t187ap05_l_…` | `https://openapi.twse.com.tw/v1/opendata/t187ap05_L` (月營收 of 2026-11) |
| `tpex_mainboard_daily_close_quotes_…` | `https://www.tpex.org.tw/openapi/v1/tpex_mainboard_daily_close_quotes` |
| `tpex_mainboard_peratio_analysis_…` | `https://www.tpex.org.tw/openapi/v1/tpex_mainboard_peratio_analysis` |
| `tpex_mopsfin_t187ap05_o_…` | `https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap05_O` |
| `tpex_3insti_daily_trading_…` | `https://www.tpex.org.tw/openapi/v1/tpex_3insti_daily_trading` |
| `tpex_mainboard_margin_balance_…` | `https://www.tpex.org.tw/openapi/v1/tpex_mainboard_margin_balance` |
| `tpex_margin_sbl_…` | `https://www.tpex.org.tw/openapi/v1/tpex_margin_sbl` |

## By date

| File | URL |
| --- | --- |
| `twse_twt44u_20261218.json` | `https://www.twse.com.tw/rwd/zh/fund/TWT44U?date=20261218&response=json` (投信 daily table), same securities. |
| `mops_t163sb04_<market>_<year>_<quarter>.html` | `https://mopsov.twse.com.tw/mops/web/ajax_t163sb04` (綜合損益表 market-wide summary), 上市 `sii` and 上櫃 `otc`, 114 Q3 to 115 Q1. |
| `mops_t163sb05_…` | `ajax_t163sb05` (資產負債表 summary), same periods. |

The MOPS pages keep 2330, 2317, 1101, 6488, 5483 and the first company of each
industry table, and lose their `<script>` and `<style>` blocks.

## What the recordings establish

The summaries are **year-to-date**: TSMC's fourth quarter of 2025 is the 114 Q4
page less the 114 Q3 page, 1,046,090,421 仟元, which equals
`TSMC_Q4_2025["營業收入淨額"]` de-cumulated from the per-company pages.
