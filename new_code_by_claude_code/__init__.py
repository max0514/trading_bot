"""
new_code_by_claude_code
-----------------------
Fixed and optimised scrapers for the trading bot.

Modules:
  - mongo            : MongoDB helper (upsert, safe DataFrame returns)
  - stock_price      : Daily stock price scraper (FinMind API)
  - monthly_revenue  : Monthly revenue scraper (TWSE MOPS)
  - quarter_report   : Quarterly financial statements scraper (TWSE MOPS)
  - crawl_everything : Unified entry-point that runs all scrapers
"""
