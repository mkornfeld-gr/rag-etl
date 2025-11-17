#!/usr/bin/env python3
"""
Test script for 8-K API functions
"""

from dotenv import load_dotenv
load_dotenv()

import os
import sys
from pathlib import Path

# Add project root to path
sys.path.insert(0, str(Path(__file__).parent))

from shared.api_clients import fmp

api_key = os.getenv('FMP_API_KEY')

print("="*60)
print("Step 1: Test single ticker (AAPL) with date range")
print("="*60)
df_aapl = fmp.get_8k_filings('AAPL', api_key, start_date='2025-01-01', end_date='2025-12-31')
print(f"AAPL 8-Ks: {len(df_aapl)}")
if len(df_aapl) > 0:
    print(df_aapl.head())
else:
    print("No 8-Ks found for AAPL")

print("\n" + "="*60)
print("Step 2: Test bulk with 3 tickers")
print("="*60)
df_bulk = fmp.get_8k_filings_bulk(
    tickers=['AAPL', 'MSFT', 'GOOGL'],
    api_key=api_key,
    start_date='2025-01-01',
    end_date='2025-12-31',
    max_workers=3
)
print(f"Total 8-Ks from 3 tickers: {len(df_bulk)}")
if len(df_bulk) > 0:
    print(df_bulk.head())

print("\n" + "="*60)
print("Step 3: Get SP500 list")
print("="*60)
df_sp500 = fmp.get_sp500_constituents(api_key)
print(f"SP500 companies: {len(df_sp500)}")
print(df_sp500.head())

print("\n" + "="*60)
print("Step 4: Test with first 10 SP500 companies")
print("="*60)
sp500_sample = df_sp500.select('ticker').head(10).to_series().to_list()
print(f"Testing tickers: {sp500_sample}")

df_sample = fmp.get_8k_filings_bulk(
    tickers=sp500_sample,
    api_key=api_key,
    start_date='2025-01-01',
    end_date='2025-12-31',
    max_workers=3
)
print(f"Total 8-Ks from sample: {len(df_sample)}")
if len(df_sample) > 0:
    print(df_sample)
