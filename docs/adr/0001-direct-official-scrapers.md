# All datasets are scraped directly from official sources

twlab targets full FinLab parity (all 123 datasets in `docs/finlab_catalog.json`), and every
dataset is collected directly from its official source — TWSE, TPEx, MOPS, TDCC, TAIFEX,
國發會, 央行 — with backfill to each archive's maximum depth, legacy formats included.
We rejected FinMind (caps coverage at its catalog, 600 req/hr free tier), a hybrid
(two collection paths to maintain), and mirroring FinLab VIP (subscription + ToS risk).
The price is a large scraper surface to maintain; the payoff is no rate limits, no
third-party catalog ceiling, and the deepest available history.

Amended 2026-12-21: FinMind was first kept as a **witness**, cross-checking samples of our own
scrapes. It is now gone from the repository altogether. The exchanges and MOPS publish most
figures more than once, so the witness reads that second official report instead. The limit of
this choice: where an exchange states a figure in one place only (TWSE's 融資餘額 and
借券賣出餘額), just the 上櫃 half of the market is cross-checked, and the other half relies on
the roll-forward Invariants.
