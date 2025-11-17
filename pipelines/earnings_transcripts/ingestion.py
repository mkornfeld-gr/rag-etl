"""
Earnings Transcripts Pipeline - Ingestion

Handles:
- Creating metadata database
- Downloading transcripts from FMP API
- Checking for new transcripts
- Adding new tickers

Uses shared utilities for FMP API calls and metadata management.
"""
import os
import polars as pl
import duckdb
from typing import Optional, List, Dict, Any
from pathlib import Path
import concurrent.futures
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Import shared utilities
import sys
sys.path.append(str(Path(__file__).parent.parent.parent))
from shared.api_clients import fmp
from shared import metadata_manager

# Configuration constants
DEFAULT_START_YEAR = 2025
TIMEZONE = 'US/Eastern'

# Get environment variables (with fallback to computed path)
project_root = os.getenv('PROJECT_ROOT')
if not project_root:
    # Compute project root from this file's location
    # This file is at: PROJECT_ROOT/pipelines/earnings_transcripts/ingestion.py
    project_root = str(Path(__file__).parent.parent.parent)

# Data root (can be overridden via environment variable)
data_root = os.getenv('DATA_ROOT')
if not data_root:
    # Fallback to local data directory if DATA_ROOT not set
    data_root = str(Path(project_root) / 'pipelines' / 'earnings_transcripts' / 'data')

# Pipeline paths
PIPELINE_DIR = Path(project_root) / 'pipelines' / 'earnings_transcripts'
METADATA_DB_PATH = str(PIPELINE_DIR / 'metadata.ddb')
DATA_DIR = Path(data_root) / 'earnings-transcripts'


########################################################################
## Helper Functions
########################################################################

def _create_empty_metadata_columns(timezone: str = TIMEZONE) -> Dict[str, pl.Expr]:
    """
    Returns dictionary of empty metadata columns with proper types
    """
    return {
        'transcript_path': pl.lit(None).cast(pl.String),
        'download_timestamp': pl.lit(None).cast(pl.Datetime).dt.replace_time_zone(timezone),
        'upload_timestamp': pl.lit(None).cast(pl.Datetime).dt.replace_time_zone(timezone),
        'deleted_timestamp': pl.lit(None).cast(pl.Datetime).dt.replace_time_zone(timezone),
        'last_updated': pl.lit(metadata_manager.get_current_timestamp(timezone)).cast(pl.Datetime).dt.convert_time_zone(timezone),
        'errors': pl.lit(None).cast(pl.String),
    }


def _pull_transcript_dates(api_key: str, year: int = DEFAULT_START_YEAR) -> pl.DataFrame:
    """
    Pulls all earnings transcript dates in the SP500 since a given starting date

    Args:
        api_key: FMP API key
        year: Starting year to filter transcripts (default: DEFAULT_START_YEAR)

    Returns:
        DataFrame with transcript dates and fiscal information
    """
    # Get SP500 tickers
    sp500_tickers = fmp.get_sp500_constituents(api_key).select('ticker').to_series().to_list()

    # Get earnings dates for all tickers in parallel
    df_dates = fmp.get_earnings_transcript_dates_bulk(sp500_tickers, api_key)

    # Parse date once and derive year/quarter from it
    return df_dates.with_columns(
        pl.col('date').str.to_date('%Y-%m-%d').alias('transcript_date')
    ).select(
        'ticker',
        'transcript_date',
        pl.col('transcript_date').dt.year().alias('transcript_year'),
        pl.col('transcript_date').dt.quarter().alias('transcript_quarter'),
        pl.col('fiscalYear').alias('fiscal_year'),
        pl.col('quarter').alias('fiscal_quarter')
    ).filter((pl.col('transcript_year') >= year) | (pl.col('transcript_year').is_null()))


########################################################################
## Creating metadata database from scratch
########################################################################

def create_metadata_table(api_key: str) -> None:
    """
    Builds the earnings transcript metadata table and creates the DuckDB database

    Creates a new metadata.ddb file with all historical transcript information
    for SP500 companies.

    Args:
        api_key: FMP API key
    """
    print("Creating earnings transcripts metadata database...")
    print("  Fetching SP500 companies...")
    df_sp500 = fmp.get_sp500_constituents(api_key)

    print("  Fetching earnings transcript dates...")
    df_transcript_dates = _pull_transcript_dates(api_key)

    # Add company info and initialize empty metadata columns
    empty_cols = _create_empty_metadata_columns()
    df_metadata = df_transcript_dates.join(df_sp500, on='ticker').with_columns(**empty_cols)

    # Create DuckDB database
    con = duckdb.connect(METADATA_DB_PATH)
    con.execute("CREATE TABLE metadata AS SELECT * FROM df_metadata")
    con.close()

    print(f"  ✓ Created metadata database at {METADATA_DB_PATH}")
    print(f"  ✓ {len(df_metadata)} transcripts tracked")


########################################################################
## Adding new tickers
########################################################################

def add_new_ticker(ticker: str, api_key: str) -> None:
    """
    Adds single new ticker to metadata

    Still need to run `download_bulk_transcripts` to download the data afterwards.

    Args:
        ticker: Stock ticker symbol to add
        api_key: FMP API key

    Raises:
        ValueError: If ticker is not found or API request fails
    """
    print(f"Adding ticker: {ticker}")

    # Fetch company profile
    profile = fmp.get_company_profile(ticker, api_key)
    df_company_info = pl.DataFrame([{
        'ticker': profile['symbol'],
        'name': profile['companyName'],
        'sector': profile['sector']
    }])

    # Fetch earnings dates
    df_earnings_dates = fmp.get_earnings_transcript_dates(ticker, api_key)

    if len(df_earnings_dates) == 0:
        raise ValueError(f"No earnings dates found for ticker {ticker}")

    # Parse date and filter by year
    empty_cols = _create_empty_metadata_columns()
    df_earnings_dates = df_earnings_dates.with_columns(
        pl.col('date').str.to_date('%Y-%m-%d').alias('transcript_date')
    ).select(
        'transcript_date',
        pl.col('transcript_date').dt.year().alias('transcript_year'),
        pl.col('transcript_date').dt.quarter().alias('transcript_quarter'),
        pl.col('fiscalYear').alias('fiscal_year'),
        pl.col('quarter').alias('fiscal_quarter')
    ).filter(pl.col('transcript_year') >= DEFAULT_START_YEAR).with_columns(**empty_cols)

    # Combine company info with earnings dates
    df_new_ticker = df_company_info.join(df_earnings_dates, how='cross').select(
        'ticker', 'transcript_date', 'transcript_year', 'transcript_quarter', 'fiscal_year', 'fiscal_quarter',
        'name', 'sector', 'transcript_path', 'download_timestamp', 'upload_timestamp', 'deleted_timestamp', 'last_updated', 'errors'
    )

    # Insert into database
    metadata_manager.insert_new_records(METADATA_DB_PATH, df_new_ticker)
    print(f"  ✓ Added {len(df_new_ticker)} transcripts for {ticker}")


########################################################################
## Downloading transcripts
########################################################################

def download_bulk_transcripts(
    api_key: str,
    tickers: Optional[List[str]] = None,
    skip_existing: bool = True,
    max_workers: int = 10
) -> None:
    """
    Bulk downloads all the earnings transcripts for every ticker

    Args:
        api_key: FMP API key
        tickers: Optional list of tickers to download. If None, downloads all tickers.
        skip_existing: If True, skips transcripts already downloaded (default: True)
        max_workers: Maximum concurrent downloads (default: 10)
    """
    def download_single_transcript(ticker: str, fiscal_year: int, fiscal_quarter: int,
                                   transcript_year: int, transcript_quarter: int) -> Dict[str, Any]:
        """Download a single transcript and return updated metadata"""
        record = {
            'ticker': ticker,
            'fiscal_year': fiscal_year,
            'fiscal_quarter': fiscal_quarter,
            'transcript_year': transcript_year,
            'transcript_quarter': transcript_quarter
        }
        try:
            # Get transcript content
            transcript_content = fmp.get_earnings_transcript(ticker, fiscal_year, fiscal_quarter, api_key)

            # Create file path
            file_path = DATA_DIR / str(transcript_year) / str(transcript_quarter) / f'{ticker}.md'
            file_path.parent.mkdir(parents=True, exist_ok=True)

            # Write transcript
            with open(file_path, 'w', encoding='utf-8') as f:
                f.write(transcript_content)

            record['download_timestamp'] = metadata_manager.get_current_timestamp()
            record['last_updated'] = metadata_manager.get_current_timestamp()
            record['transcript_path'] = str(file_path)
            return record
        except Exception as e:
            record['errors'] = str(e)
            record['last_updated'] = metadata_manager.get_current_timestamp()
            return record

    # Query metadata and apply filters
    query = 'SELECT * FROM metadata WHERE transcript_date IS NOT NULL'
    if tickers:
        ticker_list = "', '".join(tickers)
        query += f" AND ticker IN ('{ticker_list}')"
    if skip_existing:
        query += ' AND download_timestamp IS NULL'

    df_pending_downloads = metadata_manager.query_metadata(METADATA_DB_PATH, query)

    if len(df_pending_downloads) == 0:
        print("No transcripts to download.")
        return

    print(f"Downloading {len(df_pending_downloads)} transcripts...")

    # Extract transcript records to download (FMP uses fiscal year/quarter)
    pending_transcripts = df_pending_downloads.select(
        'ticker', 'fiscal_year', 'fiscal_quarter', 'transcript_year', 'transcript_quarter'
    ).rows()

    download_results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = [executor.submit(download_single_transcript, ticker, fyear, fquarter, tyear, tquarter)
                  for ticker, fyear, fquarter, tyear, tquarter in pending_transcripts]
        for future in concurrent.futures.as_completed(futures):
            try:
                result = future.result()
                download_results.append(result)
                if len(download_results) % 10 == 0:
                    print(f"  Downloaded {len(download_results)}/{len(pending_transcripts)} transcripts...")
            except Exception as e:
                print(f"Download failed: {e}")

    if not download_results:
        return

    # Update metadata database with download results
    df_updates = pl.DataFrame(download_results)
    key_cols = ['ticker', 'fiscal_year', 'fiscal_quarter', 'transcript_year', 'transcript_quarter']
    metadata_manager.bulk_update_from_dataframe(METADATA_DB_PATH, df_updates, key_cols)

    successful = len([r for r in download_results if 'download_timestamp' in r and r['download_timestamp']])
    failed = len(download_results) - successful
    print(f"  ✓ Downloaded {successful} transcripts ({failed} failed)")


########################################################################
## Checking for new transcripts
########################################################################

def check_new_transcripts(api_key: str) -> None:
    """
    Checks for new earnings transcripts and adds them to the metadata database

    Queries the API for the most recent earnings dates for each ticker, compares
    against existing metadata, and downloads any new transcripts found.

    Args:
        api_key: FMP API key
    """
    print("Checking for new transcripts...")

    # Get existing tickers
    df_metadata = metadata_manager.query_metadata(METADATA_DB_PATH)
    existing_tickers = df_metadata.select('ticker').unique().to_series().to_list()

    print(f"  Checking {len(existing_tickers)} tickers...")

    # Fetch latest earnings dates for all tickers
    df_latest_transcripts = fmp.get_latest_earnings_dates_bulk(existing_tickers, api_key)

    if len(df_latest_transcripts) == 0:
        print("  No new transcripts found.")
        return

    # Process API results into standard format
    df_latest_transcripts = df_latest_transcripts.with_columns(
        pl.col('fiscalYear').alias('fiscal_year'),
        pl.col('date').cast(pl.Date).alias('transcript_date'),
        pl.col('quarter').alias('fiscal_quarter')
    ).select(
        'ticker',
        'transcript_date',
        pl.col('transcript_date').dt.year().alias('transcript_year'),
        pl.col('transcript_date').dt.quarter().alias('transcript_quarter'),
        'fiscal_year',
        'fiscal_quarter'
    ).drop_nulls().filter(
        pl.col('transcript_date') == pl.col('transcript_date').max().over('ticker')
    ).unique()

    # Find new transcripts not in existing metadata
    df_new_transcripts = df_latest_transcripts.join(
        df_metadata,
        on=['ticker', 'transcript_date', 'transcript_year', 'transcript_quarter', 'fiscal_year', 'fiscal_quarter'],
        how='anti'
    )

    # If there are new earnings transcripts available
    if len(df_new_transcripts) > 0:
        print(f"  Found {len(df_new_transcripts)} new transcripts!")

        # Add company info
        df_new_with_company_info = df_new_transcripts.join(
            df_metadata.select('ticker', 'name', 'sector'),
            on='ticker'
        ).unique()

        # Add empty metadata columns (transcript_path, timestamps, errors)
        empty_cols = _create_empty_metadata_columns()
        df_new_with_company_info = df_new_with_company_info.with_columns(**empty_cols)

        metadata_manager.insert_new_records(METADATA_DB_PATH, df_new_with_company_info)
        print(f"  ✓ Added {len(df_new_transcripts)} new transcripts to metadata")

        # Download the new transcripts
        download_bulk_transcripts(api_key, skip_existing=True)
    else:
        print("  No new transcripts found.")
