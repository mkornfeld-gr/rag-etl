"""
Creates the metadata parquet file for the earnings data
"""
import concurrent.futures
import polars as pl
import os
from typing import Optional, List, Dict, Any
from dotenv import load_dotenv
import requests
from datetime import datetime
import pytz
import duckdb

load_dotenv()

# Configuration constants
DEFAULT_START_YEAR = 2025
MAX_WORKERS = 10
TIMEZONE = 'US/Eastern'
API_BASE_URL = 'https://financialmodelingprep.com/stable'
REQUEST_TIMEOUT = 30  # seconds

# Environment variables
fmp_api_key = os.getenv('FMP_API_KEY')
project_root = os.getenv('PROJECT_ROOT')

# Validate required environment variables
if not fmp_api_key:
    raise ValueError("FMP_API_KEY environment variable is required")
if not project_root:
    raise ValueError("PROJECT_ROOT environment variable is required")

project_dir = f'{project_root}/data_ingestion/earnings_transcripts'


########################################################################
## Helper Functions
########################################################################

def _get_current_timestamp() -> datetime:
    """Returns current timestamp in configured timezone"""
    return datetime.now(pytz.timezone(TIMEZONE))


def _create_empty_metadata_columns() -> Dict[str, pl.Expr]:
    """
    Returns dictionary of empty metadata columns with proper types
    Returns:
        Dict mapping column names to polars expressions for empty columns
    """
    return {
        'transcript_path': pl.lit(None).cast(pl.String),
        'download_timestamp': pl.lit(None).cast(pl.Datetime).dt.replace_time_zone(TIMEZONE),
        'upload_timestamp': pl.lit(None).cast(pl.Datetime).dt.replace_time_zone(TIMEZONE),
        'deleted_timestamp': pl.lit(None).cast(pl.Datetime).dt.replace_time_zone(TIMEZONE),
        'last_updated': pl.lit(_get_current_timestamp()).cast(pl.Datetime).dt.convert_time_zone(TIMEZONE),
        'errors': pl.lit(None).cast(pl.String),
    }


def _build_api_url(endpoint: str, **params) -> str:
    """
    Builds API URL with parameters
    Args:
        endpoint: API endpoint path (e.g., 'sp500-constituent')
        **params: URL parameters (apikey is added automatically)
    Returns:
        Complete API URL with parameters
    """
    params['apikey'] = fmp_api_key
    param_str = '&'.join([f'{k}={v}' for k, v in params.items()])
    return f'{API_BASE_URL}/{endpoint}?{param_str}'


########################################################################
## Creating metadata file from scratch
# This is the functionality to create the metadata from the ground up
########################################################################

def _query_metadata_ddb(query: str = 'SELECT * FROM metadata') -> pl.DataFrame:
    con = duckdb.connect(f"{project_dir}/metadata.ddb")
    df = con.execute(query).pl()
    con.close()
    return df

def _pull_sp500_names() -> pl.DataFrame:
    """
    Pull in every name from the sp500
    Returns:
        pl.DataFrame: DataFrame with columns: ticker, name, sector
    """
    url = _build_api_url('sp500-constituent')
    response = requests.get(url, timeout=REQUEST_TIMEOUT)
    return pl.DataFrame(response.json()).select(
        pl.col('symbol').alias('ticker'),
        'name',
        'sector'
    ).sort('ticker', descending=False)

def _pull_transcript_dates(year: int = DEFAULT_START_YEAR) -> pl.DataFrame:
    """
    Pulls all earnings transcript dates in the sp500 since a given starting date
    Args:
        year: Starting year to filter transcripts (default: DEFAULT_START_YEAR)
    Returns:
        pl.DataFrame: DataFrame with transcript dates and fiscal information
    """
    def fetch_ticker_transcript_dates(ticker: str) -> pl.LazyFrame:
        url = _build_api_url('earning-call-transcript-dates', symbol=ticker)
        response = requests.get(url, timeout=REQUEST_TIMEOUT)
        return pl.LazyFrame(response.json()).with_columns(
            pl.lit(ticker).alias('ticker')
        )
    sp500_tickers = _pull_sp500_names().select('ticker').to_series().to_list()
    transcript_data = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = [executor.submit(fetch_ticker_transcript_dates, ticker) for ticker in sp500_tickers]
        for future in concurrent.futures.as_completed(futures):
            try:
                result = future.result()
                transcript_data.append(result)
            except Exception as e:
                print(f"Request failed: {e}")
    # Parse date once and derive year/quarter from it to avoid duplicate parsing
    return pl.concat(transcript_data, how='diagonal').with_columns(
        pl.col('date').str.to_date('%Y-%m-%d').alias('transcript_date')
    ).select(
        'ticker',
        'transcript_date',
        pl.col('transcript_date').dt.year().alias('transcript_year'),
        pl.col('transcript_date').dt.quarter().alias('transcript_quarter'),
        pl.col('fiscalYear').alias('fiscal_year'),
        pl.col('quarter').alias('fiscal_quarter')
    ).filter((pl.col('transcript_year') >= year) | (pl.col('transcript_year').is_null())).collect()


def _create_earnings_transcript_metadata_table() -> None:
    """
    Builds the earnings transcript metadata table and creates the DuckDB database
    Creates a new metadata.ddb file with all historical transcript information
    """
    df_transcript_dates = _pull_transcript_dates()
    df_sp500 = _pull_sp500_names()
    # Add company info and initialize empty metadata columns
    empty_cols = _create_empty_metadata_columns()
    df_metadata = df_transcript_dates.join(df_sp500, on='ticker').with_columns(**empty_cols)
    con = duckdb.connect(f"{project_dir}/metadata.ddb")
    con.execute("CREATE TABLE metadata AS SELECT * FROM df_metadata")
    con.close()



########################################################################
## Downloading transcripts functionality
# This is to download and store the transcripts
########################################################################
def add_new_ticker(ticker: str) -> None:
    """
    Adds single new ticker to metadata. Still need to run `download_bulk_transcripts` to add the data afterwards
    Args:
        ticker: Stock ticker symbol to add
    Raises:
        ValueError: If ticker is not found or API request fails
    """
    # Fetch company profile
    profile_url = _build_api_url('profile', symbol=ticker)
    profile_response = requests.get(profile_url, timeout=REQUEST_TIMEOUT).json()
    if not profile_response or len(profile_response) == 0:
        raise ValueError(f"Ticker {ticker} not found or API request failed")
    df_company_info = pl.DataFrame(profile_response).select(
        pl.col('symbol').alias('ticker'),
        pl.col('companyName').alias('name'),
        'sector'
    )
    # Fetch earnings dates
    earnings_url = _build_api_url('earning-call-transcript-dates', symbol=ticker)
    earnings_response = requests.get(earnings_url, timeout=REQUEST_TIMEOUT).json()
    if not earnings_response or len(earnings_response) == 0:
        raise ValueError(f"No earnings dates found for ticker {ticker}")
    # Parse date once and derive year/quarter from it
    empty_cols = _create_empty_metadata_columns()
    df_earnings_dates = pl.DataFrame(earnings_response).with_columns(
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
    con = duckdb.connect(f'{project_dir}/metadata.ddb')
    con.execute("INSERT INTO metadata SELECT * FROM df_new_ticker")
    con.close()


def download_bulk_transcripts(tickers: Optional[List[str]] = None, skip_existing: bool = True) -> None:
    """
    Bulk downloads all the earnings transcripts for every ticker
    Args:
        tickers: Optional list of tickers to download. If None, downloads all tickers.
        skip_existing: If True, skips transcripts already downloaded (default: True)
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
            url = _build_api_url('earning-call-transcript', symbol=ticker, year=fiscal_year, quarter=fiscal_quarter)
            response = requests.get(url, timeout=REQUEST_TIMEOUT).json()
            transcript_content = response[0]['content']
            file_path = os.path.join(project_root, 'data_ingestion', 'earnings_transcripts', 'data',
                                    str(transcript_year), str(transcript_quarter), f'{ticker}.md')
            os.makedirs(os.path.dirname(file_path), exist_ok=True)
            with open(file_path, 'w', encoding='utf-8') as f:
                f.write(transcript_content)
            record['download_timestamp'] = _get_current_timestamp()
            record['last_updated'] = _get_current_timestamp()
            record['transcript_path'] = file_path
            return record
        except Exception as e:
            record['errors'] = str(e)
            record['last_updated'] = _get_current_timestamp()
            return record
    # Query metadata and apply filters
    df_pending_downloads = _query_metadata_ddb('SELECT * FROM metadata WHERE transcript_date IS NOT NULL')
    if tickers:
        df_pending_downloads = df_pending_downloads.filter(pl.col('ticker').is_in(tickers))
    if skip_existing:
        df_pending_downloads = df_pending_downloads.filter(pl.col('download_timestamp').is_null())
    # Extract transcript records to download (FMP uses fiscal year/quarter)
    pending_transcripts = df_pending_downloads.select(
        'ticker', 'fiscal_year', 'fiscal_quarter', 'transcript_year', 'transcript_quarter'
    ).rows()
    if not pending_transcripts:
        return
    download_results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = [executor.submit(download_single_transcript, ticker, fyear, fquarter, tyear, tquarter)
                  for ticker, fyear, fquarter, tyear, tquarter in pending_transcripts]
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
    key_cols = ['ticker', 'fiscal_year', 'fiscal_quarter', 'transcript_year', 'transcript_quarter']
    update_cols = [c for c in df_updates.columns if c not in key_cols]
    set_clause = ', '.join([f"{c} = df_updates.{c}" for c in update_cols])
    con = duckdb.connect(f'{project_dir}/metadata.ddb')
    con.execute(f"""
        UPDATE metadata
        SET {set_clause}
        FROM df_updates
        WHERE metadata.ticker = df_updates.ticker
            AND metadata.transcript_year = df_updates.transcript_year
            AND metadata.transcript_quarter = df_updates.transcript_quarter
            AND metadata.fiscal_year = df_updates.fiscal_year
            AND metadata.fiscal_quarter = df_updates.fiscal_quarter
    """)
    con.close()

def check_new_transcripts() -> None:
    """
    Checks for new earnings transcripts and adds them to the metadata database
    Queries the API for the most recent earnings dates for each ticker, compares
    against existing metadata, and downloads any new transcripts found.
    """
    df_metadata = _query_metadata_ddb()
    existing_tickers = df_metadata.select('ticker').unique().to_series().to_list()
    def fetch_latest_earnings_date(ticker: str) -> Optional[Dict[str, Any]]:
        """Fetch the most recent earnings date for a ticker"""
        try:
            url = _build_api_url('earning-call-transcript-dates', symbol=ticker)
            response = requests.get(url, timeout=REQUEST_TIMEOUT).json()
            latest = response[0]
            latest['ticker'] = ticker
            return latest
        except Exception as e:
            print(f"Failed to fetch earnings date for {ticker}: {e}")
            return None
    api_results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = [executor.submit(fetch_latest_earnings_date, ticker) for ticker in existing_tickers]
        for future in concurrent.futures.as_completed(futures):
            try:
                result = future.result()
                if result:
                    api_results.append(result)
            except Exception as e:
                print(f"Request failed: {e}")
    if not api_results:
        return
    # Process API results into standard format
    df_latest_transcripts = pl.DataFrame(api_results).with_columns(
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
        df_new_with_company_info = df_new_transcripts.join(
            df_metadata.select('ticker', 'name', 'sector'),
            on='ticker'
        ).unique()
        con = duckdb.connect(f"{project_dir}/metadata.ddb")
        con.execute("""
            INSERT INTO metadata (ticker, transcript_date, transcript_year, transcript_quarter, fiscal_year, fiscal_quarter, name, sector)
            SELECT ticker, transcript_date, transcript_year, transcript_quarter, fiscal_year, fiscal_quarter, name, sector
            FROM df_new_with_company_info
        """)
        con.close()
        download_bulk_transcripts()



########################################################
## Adding SP1500

df = _query_metadata_ddb().select('ticker').unique()

url = 'https://financialmodelingprep.com/stable/etf/holdings?symbol=SPTM&apikey=uTIuhuFvimLIWkDUevSQFWg65xNYo6s0'
response = requests.get(url)
df_new = pl.DataFrame(response.json())

df_new = df_new.select(pl.col('asset').alias('ticker'))

new_tickers = df_new.join(df, on='ticker',how='anti').to_series().to_list()

failed_tickers = []
for ticker in new_tickers:
    try:
        print(f'adding {ticker}')
        add_new_ticker(ticker)
        print(f'added {ticker}')
    except Exception as e:
        print(f'failed {ticker}')
        failed_tickers.append(ticker)

retry_tickers = [i for i in failed_tickers if i != ' ']

failed_tickers2 = []
for ticker in retry_tickers:
    try:
        print(f'adding {ticker}')
        add_new_ticker(ticker)
        print(f'added {ticker}')
    except Exception as e:
        print(f'failed {ticker}')
        print(e)
        failed_tickers2.append(ticker)

df_new.filter(
    (pl.col('asset') == ' ') |
        (pl.col('asset').is_in(retry_tickers))
)
