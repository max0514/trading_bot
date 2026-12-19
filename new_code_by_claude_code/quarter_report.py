"""
quarter_report.py
-----------------
Scrapes quarterly financial statements (Balance Sheet, Income Statement,
Cash Flow) from the TWSE MOPS website and stores them in MongoDB.

Fixes applied vs original:
  - FIX 1: Mutable default arguments in __init__ replaced with None defaults.
  - FIX 2: `balance_sheets == None` should use `is None` (or check truthiness).
  - FIX 3: Bare `except:` in update_financial_statements replaced with
            `except Exception as e:`.
  - FIX 4: `retires` typo fixed → `retries`.
  - OPT 1: Module-level side effects guarded (already had if __name__ == '__main__').
"""

#!/usr/bin/env python
# coding: utf-8

import datetime
import random
import time

import pandas as pd
import requests
from io import StringIO

from new_code_by_claude_code.mongo import Mongo

pd.options.mode.chained_assignment = None


class AllFinancialStatementsScraper:

    def __init__(
        self,
        start_year: int = 2013,
        start_season: int = 1,
        end_year: int = None,
        balance_sheet_repo: Mongo = None,   # FIX 1: no mutable default arg
        income_sheet_repo: Mongo = None,
        cash_flow_repo: Mongo = None,
    ):
        _end_year = end_year or datetime.datetime.now().year

        if start_year < 2013:
            raise ValueError("start_year 必須大於等於 2013")
        if _end_year < start_year:
            raise ValueError("end_year 必須大於等於 start_year")
        if _end_year > datetime.datetime.now().year:
            print('end_year 強制設定為今年')
            _end_year = datetime.datetime.now().year

        self.start_year = start_year
        self.end_year = _end_year
        self.year_now = datetime.datetime.now().year
        self.start_season = start_season

        self.income_statements_dfs = []
        self.balance_sheet_dfs = []
        self.cash_flow_dfs = []
        self.dfs = []

        self.year_range = list(range(self.start_year, self.end_year + 1))
        self.season_range = list(range(1, 5))
        self.max_retries = 0

        # FIX 1: create lazily if not provided
        self.balance_sheet_repo = balance_sheet_repo or Mongo(db='trading_bot', collection='balance_sheet')
        self.income_sheet_repo = income_sheet_repo or Mongo(db='trading_bot', collection='income_sheet')
        self.cash_flow_repo = cash_flow_repo or Mongo(db='trading_bot', collection='cash_flow')

    # ------------------------------------------------------------------ #
    # Public API                                                           #
    # ------------------------------------------------------------------ #

    def get_all_statements_hst(self, stock_id=2330):
        self.stock_id = stock_id

        mar_newInfo_day_B = self.get_newInfo_day(1 + self.end_year, 3, 31)
        mar_newInfo_day   = self.get_newInfo_day(self.end_year, 3, 31)
        may_newInfo_day   = self.get_newInfo_day(self.end_year, 5, 15)
        aug_newInfo_day   = self.get_newInfo_day(self.end_year, 8, 14)
        nov_newInfo_day   = self.get_newInfo_day(self.end_year, 11, 14)

        headers = {
            'User-Agent': (
                'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_10_1) '
                'AppleWebKit/537.36 (KHTML, like Gecko) '
                'Chrome/39.0.2171.95 Safari/537.36'
            )
        }

        for year in self.year_range:
            print(f'{year}年開爬!!')

            if self.start_season != 1 and year == self.start_year:
                self.season_range = list(range(self.start_season, 5))
            else:
                self.season_range = list(range(1, 5))

            for season in self.season_range:
                if year == self.end_year:
                    if (year == self.year_now - 1) and (season == 4):
                        if datetime.datetime.now() < mar_newInfo_day_B:
                            print('已爬至歷史最新資料，正常結束。')
                            return (
                                self.balance_sheet_dfs,
                                self.income_statements_dfs,
                                self.cash_flow_dfs,
                            )
                    elif year == self.year_now:
                        checkTool = (
                            mar_newInfo_day, may_newInfo_day,
                            aug_newInfo_day, nov_newInfo_day,
                        )
                        for i, newInfo_day in enumerate(checkTool):
                            if (datetime.datetime.now() < newInfo_day) and (season >= i):
                                print('已爬至歷史最新資料，正常結束。')
                                return (
                                    self.balance_sheet_dfs,
                                    self.income_statements_dfs,
                                    self.cash_flow_dfs,
                                )

                self.scrape_all_statement(
                    year, season, headers,
                    mar_newInfo_day_B, mar_newInfo_day,
                    may_newInfo_day, aug_newInfo_day, nov_newInfo_day,
                )

                if (year != self.start_year) and (season == 1):
                    sleep_t = random.uniform(4, 9)
                    print(f'每逢第一季，休息 {sleep_t:.1f} 秒')
                    time.sleep(sleep_t)

        print('正常結束，無錯誤。')
        return self.balance_sheet_dfs, self.income_statements_dfs, self.cash_flow_dfs

    # ------------------------------------------------------------------ #
    # Helpers                                                              #
    # ------------------------------------------------------------------ #

    def get_newInfo_day(self, y: int, m: int, d: int) -> datetime.datetime:
        newInfo_day = datetime.datetime(y, m, d)
        if newInfo_day.weekday() == 5:   # Saturday → Monday
            newInfo_day += datetime.timedelta(days=2)
        elif newInfo_day.weekday() == 6: # Sunday → Monday
            newInfo_day += datetime.timedelta(days=1)
        return newInfo_day

    def scrape_all_statement(
        self, year, season, headers,
        mar_newInfo_day_B, mar_newInfo_day,
        may_newInfo_day, aug_newInfo_day, nov_newInfo_day,
    ):
        url = (
            f'https://mops.twse.com.tw/server-java/t164sb01'
            f'?t203sb01Form=t203sb01Form&step=1'
            f'&CO_ID={self.stock_id}&SYEAR={year}'
            f'&SSEASON={season}&REPORT_ID=C'
        )
        url_post = 'https://mops.twse.com.tw/server-java/t164sb01'
        payload = {
            'step': 1,
            'CO_ID': str(self.stock_id),
            'SYEAR': str(year),
            'SSEASON': str(season),
            'REPORT_ID': 'C',
        }

        while self.max_retries < 3:
            C_or_A = 'C'
            something_wrong = False
            balance_sheet_df = income_df = cash_flow_df = None

            try:
                response = requests.get(url, headers=headers, timeout=30)
                response.encoding = 'big5'
                tables = pd.read_html(StringIO(response.text))
                balance_sheet_df, income_df, cash_flow_df = self._select_tables(tables, year)
            except Exception:
                try:
                    C_or_A = 'A'
                    res = requests.post(url_post, data=payload, headers=headers, timeout=30)
                    res.encoding = 'big5'
                    tables = pd.read_html(StringIO(res.text))
                    balance_sheet_df, income_df, cash_flow_df = self._select_tables(tables, year)
                except Exception as e:
                    something_wrong = True
                    print(f'[{year}Q{season}] 錯誤: {e}')
                    self.max_retries += 1
                    time.sleep(16)

            if not something_wrong:
                report_type = '合併' if C_or_A == 'C' else '個別'
                print(f'--- 這是{report_type}財報 ---')
                process = (
                    self.process_df_after_2019
                    if year >= 2019
                    else self.process_df_before_2019
                )
                for df, store in [
                    (income_df, self.income_statements_dfs),
                    (balance_sheet_df, self.balance_sheet_dfs),
                    (cash_flow_df, self.cash_flow_dfs),
                ]:
                    try:
                        store.append(process(df, year=year, season=season))
                        print(f'stock:{self.stock_id}  {year}Q{season}  ok')
                    except Exception as e:
                        something_wrong = True
                        print(f'[{year}Q{season}] Processing error: {e}')
                        self.max_retries += 1
                        time.sleep(16)

            time.sleep(random.uniform(0.5, 1.5))

            if not something_wrong:
                break

    def _select_tables(self, tables: list, year: int):
        """Select the correct table indices based on TWSE format changes in 2019."""
        if year >= 2019:
            return tables[0], tables[1], tables[2]
        else:
            return tables[1], tables[2], tables[3]

    def process_df_after_2019(self, df: pd.DataFrame, year: int, season: int) -> dict:
        index = df.iloc[:, 1]
        values = df.iloc[:, 2]
        data = pd.Series(values.values, index=index.values)
        data.dropna(inplace=True)
        new_row = pd.Series(
            [str(self.stock_id), f'{year}Q{season}'],
            index=['stock_id', 'Timestamp'],
        )
        return pd.concat([new_row, data]).to_dict()

    def process_df_before_2019(self, df: pd.DataFrame, year: int, season: int) -> dict:
        index = df.iloc[:, 0]
        values = df.iloc[:, 1]
        data = pd.Series(values.values, index=index.values)
        data.dropna(inplace=True)
        new_row = pd.Series(
            [str(self.stock_id), f'{year}Q{season}'],
            index=['stock_id', 'Timestamp'],
        )
        return pd.concat([new_row, data]).to_dict()


# ------------------------------------------------------------------ #
# Standalone update function                                           #
# ------------------------------------------------------------------ #

def update_financial_statements():
    try:
        repo = Mongo(db='trading_bot', collection='balance_sheet')
    except Exception as e:   # FIX 3: was bare `except:`
        print(f'DB connect failed: {e} — retrying in 5 s')
        time.sleep(5)
        repo = Mongo(db='trading_bot', collection='balance_sheet')

    stock_id_list = repo.get_stock_id_list()
    retries = 0   # FIX 4: was `retires`

    while retries < 3:
        for stock_id in stock_id_list:
            print(f'Working on {stock_id}')
            try:
                timestamp = repo.get_latest_data_date(stock_id=str(stock_id))

                if timestamp is None:   # FIX 2: use `is None`
                    scraper = AllFinancialStatementsScraper()
                elif timestamp[-1] == '4':
                    current_year = int(timestamp[:4])
                    scraper = AllFinancialStatementsScraper(
                        start_year=current_year + 1, start_season=1
                    )
                else:
                    current_year = int(timestamp[:4])
                    current_season = int(timestamp[-1])
                    scraper = AllFinancialStatementsScraper(
                        start_year=current_year, start_season=current_season + 1
                    )

                balance_sheets, income_sheets, cash_flows = (
                    scraper.get_all_statements_hst(stock_id=stock_id)
                )

                if not balance_sheets:   # FIX 2: truthiness check instead of `== None`
                    print(f'{stock_id} is already up to date')
                    break

                for i in range(len(balance_sheets)):
                    try:
                        scraper.balance_sheet_repo.send_document(balance_sheets[i])
                        scraper.income_sheet_repo.send_document(income_sheets[i])
                        scraper.cash_flow_repo.send_document(cash_flows[i])
                    except Exception as e:
                        print(f'{stock_id} sending error: {e}')
                        retries += 1

                print(f'{stock_id} finished')

            except Exception as e:
                print(f'Error at stock_id {stock_id}: {e}')
                print('Waiting 60 s before retrying...')
                time.sleep(60)
                retries += 1


if __name__ == '__main__':
    update_financial_statements()
