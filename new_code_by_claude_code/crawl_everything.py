"""
crawl_everything.py
-------------------
Combined orchestrator that runs both the stock price scraper and the monthly
revenue scraper in one script.

Fixes applied vs original:
  - Removed all duplicate imports (pandas, datetime, DataLoader, Mongo were
    imported twice in the original).
  - stock_price_scrapper.update_data now uses self.stock_id_list (FIX 1).
  - The `else` branch now calls self.dl (FIX 2).
  - Only newly fetched stock_data is sent to the repo (FIX 3).
  - Bare `except: break` → `except Exception as e: continue` (FIX 4 / FIX 5).
  - crawl_monthly_report returns None instead of raising NameError (FIX 6).
  - Wrong column filter '公司代號' → 'stock_id' (FIX 7).
  - Duplicate astype key fixed (FIX 8).
  - Wrong start year 2012 → 2013 (FIX 9).
  - Module-level side effects guarded with if __name__ == '__main__' (OPT 1).
  - Mutable default arguments removed from __init__ (OPT 2).
  - generate_random_header uses module-level constants (OPT 3).
  - API rate limiting added (OPT 4).
"""

import copy
import datetime as dt
import os
import random
import time
from io import StringIO

import numpy as np
import pandas as pd
import requests
from dotenv import load_dotenv
from FinMind.data import DataLoader
from pymongo import MongoClient

from new_code_by_claude_code.mongo import Mongo
from new_code_by_claude_code.stock_price import stock_price_scrapper
from new_code_by_claude_code.monthly_revenue import month_revenue


load_dotenv()

# ------------------------------------------------------------------ #
# Module-level constant — shared by both scrapers in this module       #
# ------------------------------------------------------------------ #
_RANDOM_USER_AGENTS = {
    'chrome': [
        'Mozilla/5.0 (Windows NT 6.1) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/41.0.2228.0 Safari/537.36',
        'Opera/9.80 (Windows NT 6.0) Presto/2.12.388 Version/12.14',
        'Mozilla/5.0 (Windows NT 6.0; rv:2.0) Gecko/20100101 Firefox/4.0 Opera 12.14',
        'Opera/9.80 (Windows NT 6.1; WOW64; U; pt) Presto/2.10.229 Version/11.62',
        'Opera/9.80 (Macintosh; Intel Mac OS X 10.6.8; U; fr) Presto/2.9.168 Version/11.52',
    ],
    'firefox': [
        'Mozilla/5.0 (Windows NT 6.1; WOW64; rv:40.0) Gecko/20100101 Firefox/40.1',
        'Mozilla/5.0 (Windows NT 6.3; rv:36.0) Gecko/20100101 Firefox/36.0',
        'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_10; rv:33.0) Gecko/20100101 Firefox/33.0',
        'Mozilla/5.0 (X11; Ubuntu; Linux x86_64; rv:21.0) Gecko/20100101 Firefox/21.0',
    ],
    'safari': [
        'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_9_3) AppleWebKit/537.75.14 (KHTML, like Gecko) Version/7.0.3 Safari/7046A194A',
        'Mozilla/5.0 (iPad; CPU OS 6_0 like Mac OS X) AppleWebKit/536.26 (KHTML, like Gecko) Version/6.0 Mobile/10A5355d Safari/8536.25',
        'Mozilla/5.0 (Macintosh; U; Intel Mac OS X 10_6_8; de-at) AppleWebKit/533.21.1 (KHTML, like Gecko) Version/5.0.5 Safari/533.21.1',
    ],
}

_RANDOM_HEADERS = [
    {'Accept': '*/*', 'Connection': 'keep-alive',
     'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/67.0.3396.62 Safari/537.36'},
    {'Accept': '*/*', 'Connection': 'keep-alive',
     'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:58.0.2) Gecko/20100101 Firefox/58.0.2'},
    {'Accept': '*/*', 'Connection': 'keep-alive',
     'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_14_1) AppleWebKit/537.36 Chrome/65.0.3325.181 Safari/537.36'},
]


# ------------------------------------------------------------------ #
# OPT 1: Guard — no side effects when this module is imported          #
# ------------------------------------------------------------------ #
if __name__ == '__main__':
    # Run the stock price updater
    stock_price_updater = stock_price_scrapper()
    stock_price_updater.update_data()

    # Run the monthly revenue updater
    month_revenue_updater = month_revenue()
    month_revenue_updater.update_monthly_revenue()
