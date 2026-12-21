#!/usr/bin/env python3
"""
Unified scraper runner - runs all scrapers sequentially.
For parallel execution, use scraper_manager.py or the dashboard.
"""
import logging
from scraper_in_pys.news_scraper import NewsScraper
from scraper_in_pys.ptt_scraper import PTTScraper
from twlab import orchestrator

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(name)s] %(levelname)s: %(message)s',
)
logger = logging.getLogger(__name__)


def main():
    logger.info("=== Starting full data collection ===")

    # 1. Market data: every twlab Dataset that is due, from its official source
    logger.info("--- Market data (twlab) ---")
    try:
        for result in orchestrator.run_due():
            logger.info(f"{result.dataset} {result.day}: {result.status}")
    except Exception as e:
        logger.error(f"twlab run failed: {e}")

    # 2. News
    logger.info("--- News ---")
    try:
        NewsScraper().update_news(stock_ids=[2330, 2317, 2454, 2308, 3008])
    except Exception as e:
        logger.error(f"News scraper failed: {e}")

    # 3. PTT
    logger.info("--- PTT ---")
    try:
        PTTScraper().update_ptt(pages=5)
    except Exception as e:
        logger.error(f"PTT scraper failed: {e}")

    logger.info("=== Full data collection complete ===")


if __name__ == '__main__':
    main()
