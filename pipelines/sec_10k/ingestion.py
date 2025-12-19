"""
SEC 10-K Pipeline - Ingestion

Handles:
- Creating metadata database
- Fetching 10-K filing information from EdgarTools
- Downloading 10-K files from SEC.gov
- Checking for new filings

Uses EdgarTools for both metadata and downloads (simpler than FMP hybrid).
"""

import os
import re
import polars as pl
import duckdb
from typing import Optional, List, Dict, Any
from pathlib import Path
from dotenv import load_dotenv
from edgar import Company, get_filings

# Load environment variables
load_dotenv()

# Import shared utilities
import sys
sys.path.insert(0, str(Path(__file__).parent.parent.parent))
from shared.api_clients import fmp, edgar_client
from shared import metadata_manager

# Configuration constants
DEFAULT_START_DATE = '2025-01-01'
DEFAULT_END_DATE = '2025-12-31'
TIMEZONE = 'US/Eastern'
FMP_API_KEY = os.getenv('FMP_API_KEY')

# Get environment variables (with fallback to computed path)
project_root = os.getenv('PROJECT_ROOT')
if not project_root:
    # Compute project root from this file's location
    # This file is at: PROJECT_ROOT/pipelines/sec_10k/ingestion.py
    project_root = str(Path(__file__).parent.parent.parent)
# Data root (can be overridden via environment variable)
data_root = os.getenv('DATA_ROOT')
if not data_root:
    # Fallback to local data directory if DATA_ROOT not set
    data_root = str(Path(project_root) / 'pipelines' / 'sec_10k' / 'data')

# Pipeline paths
PIPELINE_DIR = Path(project_root) / 'pipelines' / 'sec_10k'
METADATA_DB_PATH = str(PIPELINE_DIR / 'metadata.ddb')
DATA_DIR = Path(data_root) / 'sec-10k'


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
    https://www.sec.gov/Archives/edgar/data/320193/000032019325000077/aapl-20250927.htm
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


def _calculate_fiscal_year(filing_date) -> int:
    """
    Calculate fiscal year from filing date
    Args:
        filing_date: datetime or date object
    Returns:
        Fiscal year (int)
    """
    return filing_date.year


def _create_empty_metadata_columns(timezone: str = TIMEZONE) -> Dict[str, pl.Expr]:
    """
    Returns dictionary of empty metadata columns with proper types
    """
    return {
        'sections': pl.lit(None).cast(pl.String),  # Will store JSON array of items
        'file_path': pl.lit(None).cast(pl.String),
        'download_timestamp': pl.lit(None).cast(pl.Datetime).dt.replace_time_zone(timezone),
        'upload_timestamp': pl.lit(None).cast(pl.Datetime).dt.replace_time_zone(timezone),
        'deleted_timestamp': pl.lit(None).cast(pl.Datetime).dt.replace_time_zone(timezone),
        'last_updated': pl.lit(metadata_manager.get_current_timestamp(timezone)).cast(pl.Datetime).dt.convert_time_zone(timezone),
        'errors': pl.lit(None).cast(pl.String),
    }


def _pull_10k_filings_edgartools(
    tickers: List[str],
    start_date: str = DEFAULT_START_DATE,
    end_date: str = DEFAULT_END_DATE
) -> pl.DataFrame:
    """
    Fetch 10-K filings for tickers using EdgarTools
    Args:
        tickers: List of stock ticker symbols
        start_date: Starting date to filter filings (YYYY-MM-DD format)
        end_date: End date to filter filings (YYYY-MM-DD format)
    Returns:
        DataFrame with 10-K filings: ticker, filing_date, accession_number, fiscal info, etc.
    """
    print(f"Fetching 10-K filings for {len(tickers)} companies from {start_date} to {end_date}...")
    print("Using EdgarTools (this may take a few minutes)...")
    results = []
    for i, ticker in enumerate(tickers, 1):
        try:
            if i % 50 == 0:
                print(f"  Progress: {i}/{len(tickers)} companies processed...")
            company = Company(ticker)
            filings = company.get_filings(
                form='10-K',
                filing_date=f'{start_date}:{end_date}'
            )
            for filing in filings:
                try:
                    ten_k = filing.obj()
                    # Get period end date from 10-K object
                    period_end_date = ten_k.period_of_report if hasattr(ten_k, 'period_of_report') else None
                    # Get fiscal year
                    fiscal_year = ten_k.fiscal_year if hasattr(ten_k, 'fiscal_year') else _calculate_fiscal_year(filing.filing_date)
                    # Get document URL
                    final_link = filing.document.url if hasattr(filing, 'document') and filing.document else None
                    results.append({
                        'ticker': ticker,
                        'filing_date': filing.filing_date,
                        'accepted_date': filing.filing_date,  # EdgarTools doesn't separate these
                        'accession_number': filing.accession_number,
                        'final_link': final_link,
                        'period_end_date': period_end_date,
                        'fiscal_year': fiscal_year,
                    })
                except Exception as e:
                    print(f"  ✗ Error processing {ticker} filing {filing.accession_number}: {e}")
                    continue
        except Exception as e:
            print(f"  ✗ Error fetching 10-Ks for {ticker}: {e}")
            continue
    if not results:
        print("WARNING: No 10-K filings found!")
        return pl.DataFrame()
    print(f"Found {len(results)} 10-K filings")
    return pl.DataFrame(results)


########################################################################
## Creating metadata database from scratch
########################################################################

def create_metadata_table(
    api_key: str = FMP_API_KEY,
    start_date: str = DEFAULT_START_DATE,
    end_date: str = DEFAULT_END_DATE
) -> None:
    """
    Builds the 10-K filings metadata table and creates the DuckDB database
    Creates a new metadata.ddb file with all 10-K filings within the date range
    for SP500 companies.
    Args:
        api_key: FMP API key (for getting SP500 constituents)
        start_date: Starting date for filings (YYYY-MM-DD format, default: 2025-01-01)
        end_date: End date for filings (YYYY-MM-DD format, default: 2025-12-31)
    """
    print("="*60)
    print("Creating SEC 10-K metadata database...")
    print("="*60)
    # Get SP500 company info
    print("  Fetching SP500 companies...")
    df_sp500 = fmp.get_sp500_constituents(api_key)
    # Initialize EdgarTools identity
    edgar_client.initialize_edgar_identity()
    # Get 10-K filings using EdgarTools
    df_filings = _pull_10k_filings_edgartools(
        tickers=df_sp500.select('ticker').to_series().to_list(),
        start_date=start_date,
        end_date=end_date
    )
    if len(df_filings) == 0:
        print("WARNING: No 10-K filings found!")
        return
    print(f"Found {len(df_filings)} 10-K filings")
    # Add company info (name, sector)
    df_metadata = df_filings.join(df_sp500, on='ticker', how='left')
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
        'period_end_date',
        'fiscal_year',
        'sections',
        'file_path',
        'download_timestamp',
        'upload_timestamp',
        'deleted_timestamp',
        'last_updated',
        'errors'
    ])
    # Create DuckDB database
    print("Creating DuckDB database...")
    con = duckdb.connect(METADATA_DB_PATH)
    con.execute("CREATE TABLE metadata AS SELECT * FROM df_metadata")
    con.close()
    print(f"Created metadata database at {METADATA_DB_PATH}")
    print(f"{len(df_metadata)} 10-K filings tracked")
    print(f"{df_metadata.select('ticker').n_unique()} unique tickers")
    print(f"Fiscal years: {df_metadata.select('fiscal_year').unique().sort('fiscal_year')}")


########################################################################
## Download 10-K files using EdgarTools
########################################################################

def download_bulk_10ks(
    tickers: Optional[List[str]] = None,
    skip_existing: bool = True,
    max_workers: int = 3
) -> None:
    """
    Bulk download 10-K filings using EdgarTools
    Downloads 10-K filings as markdown files (one file per exhibit) and updates metadata.
    Directory structure:
    - data/{ticker}/{YEAR}/{YYYY-MM-DD}/main.md (main 10-K form)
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
        print("No 10-K filings to download.")
        return
    print(f"Downloading {len(df_pending)} 10-K filings with EdgarTools...")
    def download_single_10k(row: Dict[str, Any]) -> Dict[str, Any]:
        """Download a single 10-K using EdgarTools and return updated metadata"""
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
            # Fetch with EdgarTools using Company API (more reliable than accession lookup)
            # The global filing index doesn't have all historical filings, so we use Company API
            company = Company(ticker)
            filings = company.get_filings(form='10-K')

            # Find the filing with matching accession number
            filing = None
            for f in filings:
                if f.accession_number == accession_number:
                    filing = f
                    break

            if not filing:
                raise ValueError(f"Filing not found: {accession_number}")
            # Save all exhibits as markdown in the filing directory
            exhibits = edgar_client.save_10q_exhibits_as_markdown(filing, filing_dir)
            # Get 10-K metadata and sections
            filing_metadata = edgar_client.get_10q_metadata(filing)
            ten_k = filing.obj()
            sections = ten_k.items if hasattr(ten_k, 'items') else []
            # Update record
            record['download_timestamp'] = metadata_manager.get_current_timestamp(TIMEZONE)
            record['file_path'] = str(filing_dir / "main.md")  # Store path to main file
            record['sections'] = json.dumps(sections)  # Store sections as JSON
            record['last_updated'] = metadata_manager.get_current_timestamp(TIMEZONE)
            print(f"  ✓ {ticker} - {date_str} | Saved {len(exhibits)} exhibit(s) | Sections: {len(sections)}")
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
            executor.submit(download_single_10k, row)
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
    Retry downloading 10-K filings that previously failed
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
    download_bulk_10ks(
        tickers=tickers,
        skip_existing=True,  # Will download since we cleared errors and no download_timestamp
        max_workers=max_workers
    )


########################################################################
## Check for new filings (incremental updates)
########################################################################

def check_new_10ks(api_key: str, lookback_days: int = 14) -> None:
    """
    Check for new 10-K filings and add them to metadata
    Queries EdgarTools for recent 10-K filings (last N days) and adds any new ones
    to the metadata database.
    Args:
        api_key: FMP API key (for getting SP500 constituents)
        lookback_days: Number of days to look back for new filings (default: 14)
    """
    from datetime import datetime, timedelta
    print("="*60)
    print(f"Checking for new 10-K filings (last {lookback_days} days)...")
    print("="*60)
    # Get SP500 tickers
    df_sp500 = fmp.get_sp500_constituents(api_key)
    tickers = df_sp500.select('ticker').to_series().to_list()
    # Calculate lookback date
    start_date = (datetime.now() - timedelta(days=lookback_days)).strftime('%Y-%m-%d')
    end_date = datetime.now().strftime('%Y-%m-%d')
    # Initialize EdgarTools
    edgar_client.initialize_edgar_identity()
    # Fetch recent 10-K filings
    df_recent = _pull_10k_filings_edgartools(tickers, start_date, end_date)
    if len(df_recent) == 0:
        print("No new 10-K filings found.")
        return
    # Get existing filings from metadata
    df_existing = query_metadata()
    # Find new filings (by accession_number)
    existing_accessions = set(df_existing.select('accession_number').to_series().to_list())
    df_new = df_recent.filter(
        ~pl.col('accession_number').is_in(existing_accessions)
    )
    if len(df_new) == 0:
        print("No new 10-K filings to add (all already in metadata).")
        return
    print(f"Found {len(df_new)} new 10-K filings to add")
    # Add company info
    df_new = df_new.join(df_sp500, on='ticker', how='left')
    # Add empty metadata columns
    empty_cols = _create_empty_metadata_columns()
    df_new = df_new.with_columns(**empty_cols)
    # Ensure proper column order (match existing schema)
    df_new = df_new.select([
        'ticker',
        'name',
        'sector',
        'filing_date',
        'accepted_date',
        'final_link',
        'accession_number',
        'period_end_date',
        'fiscal_year',
        'sections',
        'file_path',
        'download_timestamp',
        'upload_timestamp',
        'deleted_timestamp',
        'last_updated',
        'errors'
    ])
    # Insert new records into metadata database
    con = duckdb.connect(METADATA_DB_PATH)
    con.execute("INSERT INTO metadata SELECT * FROM df_new")
    con.close()
    print(f"✓ Added {len(df_new)} new 10-K filings to metadata")
    print("Run download_bulk_10ks() to download them")
