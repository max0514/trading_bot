"""
monthly_revenue.py
------------------
Scrapes monthly revenue data from the TWSE MOPS website and stores it in MongoDB.

Fixes applied vs original:
  - FIX 1: crawl_monthly_report no longer returns undefined `cleaned_df` on
            '查無資料' responses — returns None instead.
  - FIX 2: Wrong column filter in update_monthly_revenue ('公司代號' → 'stock_id').
  - FIX 3: Duplicate dict key in astype ('上月比較增減(%)' appeared twice);
            replaced with the correct '去年同月增減(%)'.
  - FIX 4: generate_url now starts from 2013-01-01 (not 2012-01-01) matching
            the actual availability of the TWSE data format.
  - FIX 5: Bare `except: break` replaced with `except Exception as e: print(e); continue`
            so a single failed month does not abort the entire update.
  - OPT 1: generate_random_header's large user-agent dict moved to a module-level
            constant so it is not rebuilt on every call.
  - OPT 2: Module-level side effects (instantiating Mongo and running the updater)
            removed; wrapped in `if __name__ == '__main__':`.
"""

import random
import copy
import datetime as dt

import numpy as np
import pandas as pd
import requests
from io import StringIO

from new_code_by_claude_code.mongo import Mongo


# ------------------------------------------------------------------ #
# Module-level constant — built once, not on every header call        #
# ------------------------------------------------------------------ #
_RANDOM_USER_AGENTS = {
    'chrome': [
        'Mozilla/5.0 (Windows NT 6.1) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/41.0.2228.0 Safari/537.36',
        'Opera/9.80 (Windows NT 6.0) Presto/2.12.388 Version/12.14',
        'Mozilla/5.0 (Windows NT 6.0; rv:2.0) Gecko/20100101 Firefox/4.0 Opera 12.14',
        'Mozilla/5.0 (compatible; MSIE 9.0; Windows NT 6.0) Opera 12.14',
        'Opera/12.80 (Windows NT 5.1; U; en) Presto/2.10.289 Version/12.02',
        'Opera/9.80 (Windows NT 6.1; U; es-ES) Presto/2.9.181 Version/12.00',
        'Opera/9.80 (Windows NT 5.1; U; zh-sg) Presto/2.9.181 Version/12.00',
        'Opera/9.80 (Windows NT 6.1; WOW64; U; pt) Presto/2.10.229 Version/11.62',
        'Opera/9.80 (Macintosh; Intel Mac OS X 10.6.8; U; fr) Presto/2.9.168 Version/11.52',
        'Opera/9.80 (Windows NT 5.1; U; en) Presto/2.9.168 Version/11.51',
    ],
    'firefox': [
        'Mozilla/5.0 (Windows NT 6.1; WOW64; rv:40.0) Gecko/20100101 Firefox/40.1',
        'Mozilla/5.0 (Windows NT 6.3; rv:36.0) Gecko/20100101 Firefox/36.0',
        'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_10; rv:33.0) Gecko/20100101 Firefox/33.0',
        'Mozilla/5.0 (X11; Linux i586; rv:31.0) Gecko/20100101 Firefox/31.0',
        'Mozilla/5.0 (Windows NT 6.1; WOW64; rv:31.0) Gecko/20130401 Firefox/31.0',
        'Mozilla/5.0 (Windows NT 5.1; rv:31.0) Gecko/20100101 Firefox/31.0',
        'Mozilla/5.0 (X11; Ubuntu; Linux x86_64; rv:24.0) Gecko/20100101 Firefox/24.0',
        'Mozilla/5.0 (Windows NT 6.1; WOW64; rv:23.0) Gecko/20130406 Firefox/23.0',
        'Mozilla/5.0 (X11; Ubuntu; Linux x86_64; rv:21.0) Gecko/20100101 Firefox/21.0',
        'Mozilla/5.0 (Macintosh; Intel Mac OS X 10.8; rv:21.0) Gecko/20100101 Firefox/21.0',
    ],
    'safari': [
        'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_9_3) AppleWebKit/537.75.14 (KHTML, like Gecko) Version/7.0.3 Safari/7046A194A',
        'Mozilla/5.0 (iPad; CPU OS 6_0 like Mac OS X) AppleWebKit/536.26 (KHTML, like Gecko) Version/6.0 Mobile/10A5355d Safari/8536.25',
        'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_6_8) AppleWebKit/537.13+ (KHTML, like Gecko) Version/5.1.7 Safari/534.57.2',
        'Mozilla/5.0 (Macintosh; U; Intel Mac OS X 10_6_8; de-at) AppleWebKit/533.21.1 (KHTML, like Gecko) Version/5.0.5 Safari/533.21.1',
        'Mozilla/5.0 (Windows; U; Windows NT 6.1; en-US) AppleWebKit/533.20.25 (KHTML, like Gecko) Version/5.0.4 Safari/533.20.27',
    ],
}

_RANDOM_HEADERS = [
    {'Accept': '*/*', 'Connection': 'keep-alive',
     'User-Agent': 'Mozilla/5.0 (X11; Linux i686 on x86_64) AppleWebKit/537.36 Chrome/70.0.3538.67 Safari/537.36 OPR/56.0.3051.104'},
    {'Accept': '*/*', 'Connection': 'keep-alive',
     'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/67.0.3396.62 Safari/537.36 OPR/54.0.2952.64'},
    {'Accept': '*/*', 'Connection': 'keep-alive',
     'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:58.0.2) Gecko/20100101 Firefox/58.0.2'},
    {'Accept': '*/*', 'Connection': 'keep-alive',
     'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; WOW64) AppleWebKit/537.36 Chrome/61.0.3163.98 Safari/537.36'},
    {'Accept': '*/*', 'Connection': 'keep-alive',
     'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_14_1) AppleWebKit/537.36 Chrome/65.0.3325.181 Safari/537.36'},
]


class month_revenue:

    def __init__(self, mongo: Mongo = None):
        # FIX: avoid mutable default argument; create lazily if not provided
        self.mongo = mongo or Mongo(db='trading_bot', collection='month_revenue')

    # ------------------------------------------------------------------ #
    # URL Generation                                                       #
    # ------------------------------------------------------------------ #

    def generate_url(self, latest):
        """
        Generate (urls, timestamps) for every month between `latest` and now.

        FIX 4: Default start date is 2013-01-01 (the earliest available TWSE
        monthly revenue HTML data), not 2012-01-01.
        """
        if latest is None:
            latest = pd.Timestamp(2013, 1, 1)   # FIX 4: was 2012
        else:
            latest = pd.Timestamp(latest)

        date_range = pd.date_range(latest, dt.datetime.now(), freq='1ME')
        # Skip the first entry — that date is already in the DB
        date_range = date_range[1:]

        urls, all_time = [], []
        for date in date_range:
            year = date.year
            month = date.month
            all_time.append(date.strftime('%Y-%m-%d'))
            # TWSE uses the ROC calendar (year - 1911)
            url = (
                f'https://mops.twse.com.tw/nas/t21/sii/t21sc03_'
                f'{year - 1911}_{month}_0.html'
            )
            urls.append(url)

        return urls, all_time

    # ------------------------------------------------------------------ #
    # Crawling                                                             #
    # ------------------------------------------------------------------ #

    def crawl_monthly_report(self, url: str, time: str) -> pd.DataFrame | None:
        """
        Fetch and parse a single month's revenue report.

        FIX 1: Returns None (instead of raising NameError) when the page
        contains '查無資料' (no data found).
        """
        r = requests.get(url, headers=self.generate_random_header(), timeout=30)
        r.encoding = 'big5'

        if '查無資料' in r.text:
            # No data for this period — return None so caller can skip
            return None

        dfs = pd.read_html(StringIO(r.text))
        return self._processing_html(dfs, time)

    def _processing_html(self, dfs: list, time: str) -> pd.DataFrame:
        """Parse raw HTML tables into a clean DataFrame."""
        # Keep only the relevant table (5 < cols <= 11)
        df = pd.concat([d for d in dfs if 5 < d.shape[1] <= 11])

        # Drop the remarks column if present
        df.drop(columns=['備註'], axis=1, inplace=True, errors='ignore')

        # Use the innermost column header level
        df.columns = df.columns.get_level_values(-1)

        # Drop columns we don't need
        df = df.drop(columns=['當月累計營收', '公司名稱'], errors='ignore')

        # Replace placeholder text with NaN
        df = df.replace('不適用', np.nan)

        # Insert the period timestamp
        df.insert(1, 'Timestamp', time)

        # Standardise column names
        df.columns = [
            'stock_id', 'Timestamp',
            '當月營收', '上月營收', '去年當月營收',
            '上月比較增減(%)', '去年同月增減(%)',
            '去年累計營收', '前期比較增減(%)',
        ]

        # FIX 3: Cast all numeric columns — '去年同月增減(%)' was previously
        # missing because the key '上月比較增減(%)' was duplicated.
        df = df.astype({
            '當月營收': float,
            '上月營收': float,
            '去年當月營收': float,
            '上月比較增減(%)': float,
            '去年同月增減(%)': float,   # FIX 3
            '去年累計營收': float,
            '前期比較增減(%)': float,
        })

        # Remove subtotal rows
        df = df[df['stock_id'] != '合計']
        return df

    # ------------------------------------------------------------------ #
    # Headers                                                              #
    # ------------------------------------------------------------------ #

    def generate_random_header(self) -> dict:
        """
        OPT 1: User-agent lists are now module-level constants, so this
        method just samples from them — no expensive list construction per call.
        """
        browser = random.choice(list(_RANDOM_USER_AGENTS.keys()))
        user_agent = random.choice(_RANDOM_USER_AGENTS[browser])
        header = copy.copy(random.choice(_RANDOM_HEADERS))
        header['User-Agent'] = user_agent
        return header

    # ------------------------------------------------------------------ #
    # Main update logic                                                    #
    # ------------------------------------------------------------------ #

    def update_monthly_revenue(self, stock_code: str = None):
        """
        Fetch every missing month since the last DB entry and upsert the records.

        FIX 5: `except: break` replaced with `except Exception as e: continue`
        so a single failed month does not abort the whole update.
        FIX 2: Filters on 'stock_id' (the correct column name after renaming),
        not '公司代號'.
        """
        latest = self.mongo.get_latest_data_date()
        print(f'[update_monthly_revenue] Latest data date: {latest}')

        urls, all_time = self.generate_url(latest)

        for url, period in zip(urls, all_time):
            try:
                df = self.crawl_monthly_report(url, period)

                if df is None:
                    print(f'[update_monthly_revenue] No data for {period}, skipping.')
                    continue

                # FIX 2: correct column name after _processing_html rename
                if stock_code:
                    df = df[df['stock_id'] == stock_code]

                records = df.to_dict('records')
                for record in records:
                    self.mongo.send_document(record)

            except Exception as e:
                # FIX 5: log the error and continue to the next month
                print(f'[update_monthly_revenue] Error for {period}: {e}')
                continue


# ------------------------------------------------------------------ #
# OPT 2: Guard module-level execution — importing this file no longer  #
# triggers DB connections or HTTP requests.                             #
# ------------------------------------------------------------------ #
if __name__ == '__main__':
    updater = month_revenue()
    updater.update_monthly_revenue()
