# inventory fixtures

| File | Provenance |
| --- | --- |
| `tdcc_1_5_20261218.csv.gz` | **Real recording.** `GET https://opendata.tdcc.com.tw/getOD.ashx?id=1-5`, recorded 2026-12-20, gzipped and otherwise unmodified: 4,160 securities × 17 持股分級 as of 2026-12-18. Stock IDs are space-padded. |

The file is replaced every week and TDCC keeps no archive, so this recording
cannot be made again.

Levels 1 to 15 are holding sizes, 16 is 差異數調整 and 17 is the total.
