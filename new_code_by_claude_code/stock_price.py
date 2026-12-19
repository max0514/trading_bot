"""
stock_price.py
--------------
Fetches daily stock price data from FinMind API and stores it in MongoDB.

Fixes applied vs original:
  - FIX 1: `update_data` loop uses `self.stock_id_list` (was iterating the
            module-level global `stock_id_list`).
  - FIX 2: The `else` branch now calls `self.dl` (was calling the module-level
            global `dl` instance).
  - FIX 3: Only newly fetched `stock_data` is sent to the repo — previously
            `pd.concat([df, stock_data])` was re-sending all existing records
            on every run, causing massive duplication.
  - FIX 4: Bare `except: break` replaced with `except Exception as e: continue`
            so a single failed stock does not abort the whole update loop.
  - OPT 1: Added `time.sleep(0.5)` rate-limiting between API calls.
  - OPT 2: Module-level side effects (DB connect, CSV read, instantiating the
            scraper and running it) removed; wrapped in `if __name__ == '__main__':`.
  - OPT 3: Removed mutable default argument for `repo`/`stock_id_list` in __init__.
"""

import datetime as dt
import os
import time

import pandas as pd
from dotenv import load_dotenv
from FinMind.data import DataLoader

from new_code_by_claude_code.mongo import Mongo


load_dotenv()

# Rate-limit delay between API calls (seconds)
API_SLEEP_SECONDS = 0.5


class stock_price_scrapper:

    def __init__(self, stock_id_list=None, repo=None):
        # OPT 3: lazy defaults — no DB connection at class-definition time
        _repo = repo or Mongo(db='trading_bot', collection='stock_price')
        self.stock_id_list = stock_id_list or _repo.get_stock_id_list()
        self.repo = _repo

        # Login to FinMind
        self.dl = DataLoader()
        self.dl.login_by_token(api_token=os.getenv('FINMIND_API_KEY'))
        self.dl.login(
            user_id=os.getenv('FINMIND_USER_ID'),
            password=os.getenv('FINMIND_PASSWORD'),
        )

    # ------------------------------------------------------------------ #
    # Internal helpers                                                     #
    # ------------------------------------------------------------------ #

    def _send_to_repo(self, df: pd.DataFrame, repo: Mongo):
        """Rename the 'date' column and upsert every row into MongoDB."""
        df = df.copy()
        df.rename(columns={'date': 'Timestamp'}, inplace=True)
        records = df.to_dict(orient='records')
        for record in records:
            repo.send_document(record)

    # ------------------------------------------------------------------ #
    # Main update logic                                                    #
    # ------------------------------------------------------------------ #

    def update_data(self):
        """
        For each stock, fetch only the missing price rows since the last
        DB entry and upsert them.

        FIX 1: iterates `self.stock_id_list` (not global).
        FIX 2: `else` branch uses `self.dl`.
        FIX 3: only `stock_data` (new records) is sent, not the full concat.
        FIX 4: continues to the next stock on error instead of breaking.
        OPT 1: sleeps between API calls to respect rate limits.
        """
        repo = Mongo('trading_bot', 'stock_price')
        today = dt.datetime.now().strftime('%Y-%m-%d')
        weekday = dt.datetime.now().weekday()

        print('[update_data] Sending started')

        for stock_id in self.stock_id_list:   # FIX 1: self.stock_id_list
            try:
                stock_id = str(stock_id)
                df = self.repo.get_data_by_stock_id(stock_id)

                if not df.empty:
                    current_date = pd.to_datetime(df['Timestamp'].iloc[-1])
                    data_start_date = (
                        current_date + pd.DateOffset(days=1)
                    ).strftime('%Y-%m-%d')

                    if data_start_date == today and weekday < 5:
                        print(f'[update_data] {stock_id} is up-to-date')
                        continue

                    if weekday >= 5:
                        print('[update_data] Weekend — nothing to fetch.')
                        return

                    stock_data = self.dl.taiwan_stock_daily(     # FIX 2: self.dl
                        stock_id=stock_id,
                        start_date=data_start_date,
                    )

                else:
                    # No existing data — backfill from 2013
                    stock_data = self.dl.taiwan_stock_daily(     # FIX 2: self.dl
                        stock_id=stock_id,
                        start_date='2013-01-01',
                    )

                if stock_data is not None and not stock_data.empty:
                    # FIX 3: send only the newly fetched rows — not the concat
                    self._send_to_repo(stock_data, repo)
                    print(f'[update_data] Sent {stock_id} ({len(stock_data)} rows)')

            except Exception as e:
                # FIX 4: log the error and move on to the next stock
                print(f'[update_data] Error for {stock_id}: {e}')
                continue

            # OPT 1: be polite to the FinMind rate limiter
            time.sleep(API_SLEEP_SECONDS)

        print('[update_data] Finished.')


# ------------------------------------------------------------------ #
# OPT 2: Guard — importing this module no longer triggers side effects #
# ------------------------------------------------------------------ #
if __name__ == '__main__':
    updater = stock_price_scrapper()
    updater.update_data()
