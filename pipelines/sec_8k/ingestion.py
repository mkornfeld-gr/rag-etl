"""
SEC 8-K Pipeline - Ingestion

Handles:
- Creating metadata database
- Fetching 8-K filing information from FMP API
- Downloading HTML files from SEC.gov (TODO: implement later)
- Checking for new filings

Uses shared utilities for FMP API calls and metadata management.
"""

import os
import re
import polars as pl
import duckdb
from typing import Optional, List, Dict, Any
from pathlib import Path
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Import shared utilities
import sys
sys.path.insert(0, str(Path(__file__).parent.parent.parent))
from shared.api_clients import fmp, edgar_client
from shared import metadata_manager

# Configuration constants
DEFAULT_START_DATE = '2025-01-01'  # Start from 2025
DEFAULT_END_DATE = '2025-12-31'    # End of 2025
TIMEZONE = 'US/Eastern'

# Get environment variables (with fallback to computed path)
project_root = os.getenv('PROJECT_ROOT')
if not project_root:
    # Compute project root from this file's location
    # This file is at: PROJECT_ROOT/pipelines/sec_8k/ingestion.py
    project_root = str(Path(__file__).parent.parent.parent)

# Data root (can be overridden via environment variable)
data_root = os.getenv('DATA_ROOT')
if not data_root:
    # Fallback to local data directory if DATA_ROOT not set
    data_root = str(Path(project_root) / 'pipelines' / 'sec_8k' / 'data')

# Pipeline paths
PIPELINE_DIR = Path(project_root) / 'pipelines' / 'sec_8k'
METADATA_DB_PATH = str(PIPELINE_DIR / 'metadata.ddb')
DATA_DIR = Path(data_root) / 'sec-8k'


########################################################################
## Helper Functions
########################################################################

def query_metadata(query: str = 'SELECT * FROM metadata') -> pl.DataFrame:
    """
    Query the metadata DuckDB database
    Args:
        query: SQL query to execute (default: SELECT *)
    Returns:
        Polars DataFrame with query results
    """
    return metadata_manager.query_metadata(METADATA_DB_PATH, query)


def _extract_accession_number(final_link: str) -> Optional[str]:
    """
    Extract accession number from SEC final_link URL
    Example URL:
    https://www.sec.gov/Archives/edgar/data/320193/000032019325000077/a8-kex991q4202509272025.htm
    Accession number in path: 000032019325000077
    Formatted: 0000320193-25-000077
    """
    if not final_link:
        return None
    # Extract accession number from URL path
    # Pattern: /edgar/data/{cik}/{accession_no_raw}/{filename}
    match = re.search(r'/edgar/data/\d+/(\d+)/', final_link)
    if not match:
        return None
    raw_accession = match.group(1)
    # Format: XXXXXXXXXX-YY-ZZZZZZ (10 digits, 2 digits, 6 digits with dashes)
    if len(raw_accession) == 18:
        # Format: XXXXXXXXXX + YY + ZZZZZZ
        return f"{raw_accession[:10]}-{raw_accession[10:12]}-{raw_accession[12:]}"
    return None


def _create_empty_metadata_columns(timezone: str = TIMEZONE) -> Dict[str, pl.Expr]:
    """
    Returns dictionary of empty metadata columns with proper types
    Note: accession_number is extracted from final_link, not included here
    """
    return {
        'file_path': pl.lit(None).cast(pl.String),
        'eight_k_items': pl.lit(None).cast(pl.String),  # Will store JSON array
        'has_press_release': pl.lit(None).cast(pl.Boolean),
        'download_timestamp': pl.lit(None).cast(pl.Datetime).dt.replace_time_zone(timezone),
        'upload_timestamp': pl.lit(None).cast(pl.Datetime).dt.replace_time_zone(timezone),
        'deleted_timestamp': pl.lit(None).cast(pl.Datetime).dt.replace_time_zone(timezone),
        'last_updated': pl.lit(metadata_manager.get_current_timestamp(timezone)).cast(pl.Datetime).dt.convert_time_zone(timezone),
        'errors': pl.lit(None).cast(pl.String),
    }


def _pull_8k_filings(
    api_key: str,
    start_date: str = DEFAULT_START_DATE,
    end_date: str = DEFAULT_END_DATE
) -> pl.DataFrame:
    """
    Pulls all 8-K filings for SP500 companies within a date range
    Args:
        api_key: FMP API key
        start_date: Starting date to filter filings (YYYY-MM-DD format)
        end_date: End date to filter filings (YYYY-MM-DD format)
    Returns:
        DataFrame with 8-K filings: ticker, filing_date, accepted_date, final_link
    """
    # Get SP500 tickers
    print("Fetching SP500 constituents...")
    sp500_tickers = fmp.get_sp500_constituents(api_key).select('ticker').to_series().to_list()
    print(f"  Fetching 8-K filings for {len(sp500_tickers)} companies from {start_date} to {end_date}...")
    # Get 8-K filings for all tickers in parallel
    df_filings = fmp.get_8k_filings_bulk(
        tickers=sp500_tickers,
        api_key=api_key,
        start_date=start_date,
        end_date=end_date,
        page=0,
        limit=200,
        max_workers=3
    )
    return df_filings


########################################################################
## Creating metadata database from scratch
########################################################################

def create_metadata_table(
    api_key: str,
    start_date: str = DEFAULT_START_DATE,
    end_date: str = DEFAULT_END_DATE
) -> None:
    """
    Builds the 8-K filings metadata table and creates the DuckDB database
    Creates a new metadata.ddb file with all 8-K filings within the date range
    for SP500 companies.
    Args:
        api_key: FMP API key
        start_date: Starting date for filings (YYYY-MM-DD format, default: 2025-01-01)
        end_date: End date for filings (YYYY-MM-DD format, default: 2025-12-31)
    """
    print("="*60)
    print("Creating SEC 8-K metadata database...")
    print("="*60)
    # Get SP500 company info
    print("  Fetching SP500 companies...")
    df_sp500 = fmp.get_sp500_constituents(api_key)
    # Get 8-K filings
    df_filings = _pull_8k_filings(api_key, start_date, end_date)
    if len(df_filings) == 0:
        print("WARNING: No 8-K filings found!")
        return
    print(f"Found {len(df_filings)} 8-K filings")
    # Add company info (name, sector)
    df_metadata = df_filings.join(df_sp500, on='ticker', how='left')
    # Extract accession numbers from final_link
    print("  Extracting accession numbers from URLs...")
    df_metadata = df_metadata.with_columns(
        pl.col('final_link').map_elements(_extract_accession_number, return_dtype=pl.String).alias('accession_number')
    )
    # Add empty metadata columns
    empty_cols = _create_empty_metadata_columns()
    df_metadata = df_metadata.with_columns(**empty_cols)
    # Ensure proper column order
    df_metadata = df_metadata.select([
        'ticker',
        'name',
        'sector',
        'filing_date',
        'accepted_date',
        'final_link',
        'accession_number',
        'eight_k_items',
        'has_press_release',
        'file_path',
        'download_timestamp',
        'upload_timestamp',
        'deleted_timestamp',
        'last_updated',
        'errors'
    ])
    # Create DuckDB database
    print("  Creating DuckDB database...")
    con = duckdb.connect(METADATA_DB_PATH)
    con.execute("CREATE TABLE metadata AS SELECT * FROM df_metadata")
    con.close()
    print(f"Created metadata database at {METADATA_DB_PATH}")
    print(f"{len(df_metadata)} 8-K filings tracked")
    print(f"{df_metadata.select('ticker').n_unique()} unique tickers")


########################################################################
## Download 8-K files using EdgarTools
########################################################################


def download_bulk_8ks(
    tickers: Optional[List[str]] = None,
    skip_existing: bool = True,
    max_workers: int = 3  # Conservative: SEC limit is 10 req/sec, EdgarTools adds delays
) -> None:
    """
    Bulk download 8-K filings using EdgarTools
    Downloads 8-K filings as markdown files (one file per exhibit) and updates metadata.
    Directory structure:
    - data/{ticker}/{YEAR}/{YYYY-MM-DD}/main.md (main 8-K form)
    - data/{ticker}/{YEAR}/{YYYY-MM-DD}/pr_1.md (press release, if present)
    NOTE: SEC rate limit is 10 requests/second. EdgarTools handles rate limiting
    automatically (~0.3 req/sec observed). With max_workers=3, we stay well under the limit.
    Args:
        tickers: Optional list of tickers to download. If None, downloads all.
        skip_existing: If True, skips filings already downloaded (default: True)
        max_workers: Maximum concurrent downloads (default: 3, conservative for SEC limits)
    """
    import concurrent.futures
    import json
    # Initialize EdgarTools identity
    edgar_client.initialize_edgar_identity()
    # Build query for pending downloads
    query = 'SELECT * FROM metadata WHERE accession_number IS NOT NULL'
    if skip_existing:
        query += ' AND download_timestamp IS NULL'
    if tickers:
        ticker_list = "', '".join(tickers)
        query += f" AND ticker IN ('{ticker_list}')"
    df_pending = query_metadata(query)
    if len(df_pending) == 0:
        print("No 8-K filings to download.")
        return
    print(f"Downloading {len(df_pending)} 8-K filings with EdgarTools...")
    def download_single_8k(row: Dict[str, Any]) -> Dict[str, Any]:
        """Download a single 8-K using EdgarTools and return updated metadata"""
        ticker = row['ticker']
        filing_date = row['filing_date']
        accession_number = row['accession_number']
        # Build filing directory: data/{ticker}/{YEAR}/{YYYY-MM-DD}/
        year = filing_date.year
        date_str = filing_date.strftime('%Y-%m-%d')
        filing_dir = DATA_DIR / ticker / str(year) / date_str
        record = {
            'ticker': ticker,
            'filing_date': filing_date,
        }
        print(f"Downloading {ticker} - {date_str} (EdgarTools)...")
        try:
            # Fetch with EdgarTools
            filing = edgar_client.get_filing_by_accession(accession_number)
            if not filing:
                raise ValueError(f"Filing not found: {accession_number}")
            # Save all exhibits as markdown in the filing directory
            exhibits = edgar_client.save_filing_exhibits_as_markdown(filing, filing_dir)
            # Get 8-K metadata
            filing_metadata = edgar_client.get_filing_metadata(filing)
            # Update record
            record['download_timestamp'] = metadata_manager.get_current_timestamp(TIMEZONE)
            record['file_path'] = str(filing_dir / "main.md")  # Store path to main file
            record['eight_k_items'] = json.dumps(filing_metadata['items'])  # Store as JSON
            record['has_press_release'] = filing_metadata['has_press_release']
            record['last_updated'] = metadata_manager.get_current_timestamp(TIMEZONE)
            print(f"  ✓ {ticker} - {date_str} | Saved {len(exhibits)} exhibit(s)")
            return record
        except Exception as e:
            record['errors'] = str(e)
            record['last_updated'] = metadata_manager.get_current_timestamp(TIMEZONE)
            print(f"  ✗ {ticker} - {date_str}: {e}")
            return record
    # Download in parallel (EdgarTools handles rate limiting)
    download_results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = [
            executor.submit(download_single_8k, row)
            for row in df_pending.iter_rows(named=True)
        ]
        for future in concurrent.futures.as_completed(futures):
            try:
                result = future.result()
                download_results.append(result)
            except Exception as e:
                print(f"Download failed: {e}")
    if not download_results:
        return
    # Update metadata database with download results
    df_updates = pl.DataFrame(download_results)
    key_cols = ['ticker', 'filing_date']
    metadata_manager.bulk_update_from_dataframe(METADATA_DB_PATH, df_updates, key_cols, TIMEZONE)
    successful = len([r for r in download_results if 'download_timestamp' in r and r['download_timestamp']])
    failed = len(download_results) - successful
    print(f"\n✓ Downloaded {successful} filings successfully ({failed} failed)")


########################################################################
## Retry failed downloads
########################################################################

def retry_failed_downloads(
    tickers: Optional[List[str]] = None,
    max_workers: int = 3
) -> None:
    """
    Retry downloading 8-K filings that previously failed

    Queries metadata for records with errors, clears the errors, and attempts
    to download them again using EdgarTools.

    Args:
        tickers: Optional list of tickers to retry. If None, retries all failed downloads.
        max_workers: Maximum concurrent downloads (default: 3)
    """
    # Build query for failed downloads
    query = 'SELECT * FROM metadata WHERE errors IS NOT NULL AND accession_number IS NOT NULL'
    if tickers:
        ticker_list = "', '".join(tickers)
        query += f" AND ticker IN ('{ticker_list}')"

    df_failed = query_metadata(query)

    if len(df_failed) == 0:
        print("No failed downloads to retry.")
        return

    print(f"Retrying {len(df_failed)} failed downloads...")

    # Clear errors before retrying
    df_clear_errors = df_failed.select(['ticker', 'filing_date']).with_columns(
        pl.lit(None).cast(pl.String).alias('errors'),
        pl.lit(metadata_manager.get_current_timestamp(TIMEZONE)).cast(pl.Datetime).dt.convert_time_zone(TIMEZONE).alias('last_updated')
    )
    metadata_manager.bulk_update_from_dataframe(METADATA_DB_PATH, df_clear_errors, ['ticker', 'filing_date'], TIMEZONE)

    # Now download them using the existing function
    download_bulk_8ks(
        tickers=tickers,
        skip_existing=True,  # Will download since we cleared errors and no download_timestamp
        max_workers=max_workers
    )


########################################################################
## TODO: Check for new filings (implement later)
########################################################################

def check_new_8ks(api_key: str) -> None:
    """
    Check for new 8-K filings and add them to metadata

    Args:
        api_key: FMP API key

    TODO: Implement this function
    """
    raise NotImplementedError("Check new filings not yet implemented")
