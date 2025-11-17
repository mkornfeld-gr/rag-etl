"""
Financial Modeling Prep (FMP) API client

Provides functions for interacting with the FMP API:
- Company data (SP500, profiles, etc.)
- Earnings transcripts and dates

All functions use ThreadPoolExecutor for parallel requests where appropriate.
"""

import requests
import polars as pl
import concurrent.futures
from typing import List, Dict, Any, Optional


# Configuration constants
API_BASE_URL = 'https://financialmodelingprep.com/stable'
REQUEST_TIMEOUT = 30  # seconds
MAX_WORKERS = 10


def build_api_url(endpoint: str, api_key: str, **params) -> str:
    """
    Build FMP API URL with parameters
    Args:
        endpoint: API endpoint path (e.g., 'sp500-constituent')
        api_key: FMP API key
        **params: URL parameters (apikey is added automatically)
    Returns:
        Complete API URL with parameters
    """
    params['apikey'] = api_key
    param_str = '&'.join([f'{k}={v}' for k, v in params.items()])
    return f'{API_BASE_URL}/{endpoint}?{param_str}'


########################################################################
## Company Data
########################################################################

def get_sp500_constituents(api_key: str) -> pl.DataFrame:
    """
    Get all SP500 constituent companies

    Args:
        api_key: FMP API key

    Returns:
        DataFrame with columns: ticker, name, sector
    """
    url = build_api_url('sp500-constituent', api_key)
    response = requests.get(url, timeout=REQUEST_TIMEOUT)
    return pl.DataFrame(response.json()).select(
        pl.col('symbol').alias('ticker'),
        'name',
        'sector'
    ).sort('ticker', descending=False)


def get_etf_holdings(etf_symbol: str, api_key: str) -> pl.DataFrame:
    """
    Get holdings of an ETF (useful for getting broader stock lists)

    Args:
        etf_symbol: ETF symbol (e.g., 'SPTM' for SP1500)
        api_key: FMP API key

    Returns:
        DataFrame with holdings information
    """
    url = build_api_url('etf/holdings', api_key, symbol=etf_symbol)
    response = requests.get(url, timeout=REQUEST_TIMEOUT)
    return pl.DataFrame(response.json())


def get_company_profile(ticker: str, api_key: str) -> Dict[str, Any]:
    """
    Get company profile information

    Args:
        ticker: Stock ticker symbol
        api_key: FMP API key

    Returns:
        Dictionary with company profile data

    Raises:
        ValueError: If ticker not found or API request fails
    """
    url = build_api_url('profile', api_key, symbol=ticker)
    response = requests.get(url, timeout=REQUEST_TIMEOUT).json()

    if not response or len(response) == 0:
        raise ValueError(f"Ticker {ticker} not found or API request failed")

    return response[0]


########################################################################
## Earnings Transcripts
########################################################################

def get_earnings_transcript_dates(ticker: str, api_key: str) -> pl.DataFrame:
    """
    Get all earnings transcript dates for a ticker

    Args:
        ticker: Stock ticker symbol
        api_key: FMP API key

    Returns:
        DataFrame with transcript dates and fiscal information
    """
    url = build_api_url('earning-call-transcript-dates', api_key, symbol=ticker)
    response = requests.get(url, timeout=REQUEST_TIMEOUT)
    return pl.LazyFrame(response.json()).with_columns(
        pl.lit(ticker).alias('ticker')
    ).collect()


def get_earnings_transcript_dates_bulk(
    tickers: List[str],
    api_key: str,
    max_workers: int = MAX_WORKERS
) -> pl.DataFrame:
    """
    Get earnings transcript dates for multiple tickers in parallel

    Args:
        tickers: List of stock ticker symbols
        api_key: FMP API key
        max_workers: Maximum concurrent API requests (default: 10)

    Returns:
        DataFrame with transcript dates for all tickers
    """
    def fetch_ticker_dates(ticker: str) -> pl.LazyFrame:
        return get_earnings_transcript_dates(ticker, api_key).lazy()

    transcript_data = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = [executor.submit(fetch_ticker_dates, ticker) for ticker in tickers]
        for future in concurrent.futures.as_completed(futures):
            try:
                result = future.result()
                transcript_data.append(result)
            except Exception as e:
                print(f"Request failed: {e}")

    if not transcript_data:
        return pl.DataFrame()

    return pl.concat(transcript_data, how='diagonal').collect()


def get_earnings_transcript(
    ticker: str,
    year: int,
    quarter: int,
    api_key: str
) -> str:
    """
    Get earnings transcript content

    Args:
        ticker: Stock ticker symbol
        year: Fiscal year
        quarter: Fiscal quarter (1-4)
        api_key: FMP API key

    Returns:
        Transcript content as string

    Raises:
        ValueError: If transcript not found
    """
    url = build_api_url('earning-call-transcript', api_key, symbol=ticker, year=year, quarter=quarter)
    response = requests.get(url, timeout=REQUEST_TIMEOUT).json()

    if not response or len(response) == 0:
        raise ValueError(f"Transcript not found for {ticker} Q{quarter} {year}")

    return response[0]['content']


def get_latest_earnings_date(ticker: str, api_key: str) -> Optional[Dict[str, Any]]:
    """
    Get the most recent earnings date for a ticker

    Args:
        ticker: Stock ticker symbol
        api_key: FMP API key

    Returns:
        Dictionary with latest earnings date info, or None if not found
    """
    try:
        url = build_api_url('earning-call-transcript-dates', api_key, symbol=ticker)
        response = requests.get(url, timeout=REQUEST_TIMEOUT).json()
        if response and len(response) > 0:
            latest = response[0]
            latest['ticker'] = ticker
            return latest
    except Exception as e:
        print(f"Failed to fetch earnings date for {ticker}: {e}")
    return None


def get_latest_earnings_dates_bulk(
    tickers: List[str],
    api_key: str,
    max_workers: int = MAX_WORKERS
) -> pl.DataFrame:
    """
    Get latest earnings dates for multiple tickers in parallel

    Args:
        tickers: List of stock ticker symbols
        api_key: FMP API key
        max_workers: Maximum concurrent API requests (default: 10)

    Returns:
        DataFrame with latest earnings dates
    """
    api_results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = [executor.submit(get_latest_earnings_date, ticker, api_key) for ticker in tickers]
        for future in concurrent.futures.as_completed(futures):
            try:
                result = future.result()
                if result:
                    api_results.append(result)
            except Exception as e:
                print(f"Request failed: {e}")

    if not api_results:
        return pl.DataFrame()

    return pl.DataFrame(api_results)




########################################################################
## SEC 8-K Filings
########################################################################

def get_8k_filings(
    ticker: str,
    api_key: str,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    page: int = 0,
    limit: int = 200
) -> pl.DataFrame:
    """
    Get all 8-K filings for a given ticker
    Args:
        ticker: Stock ticker symbol
        api_key: FMP API key
        start_date: Optional start date (YYYY-MM-DD format)
        end_date: Optional end date (YYYY-MM-DD format)
        page: Page number for pagination (default: 0)
        limit: Maximum number of filings to return per page (default: 200)
    Returns:
        DataFrame with columns: ticker, filing_date, accepted_date, final_link
    """
    params = {'symbol': ticker, 'page': page, 'limit': limit}
    if start_date:
        params['from'] = start_date
    if end_date:
        params['to'] = end_date
    url = build_api_url('sec-filings-search/symbol', api_key, **params)
    response = requests.get(url, timeout=REQUEST_TIMEOUT)

    # Handle empty or invalid responses
    try:
        response_data = response.json()
    except:
        return pl.DataFrame()

    if not response_data:
        return pl.DataFrame()

    df = pl.DataFrame(response_data)

    # Check if we have data and the expected columns
    if len(df) == 0:
        return pl.DataFrame()

    # Check if required columns exist
    required_cols = ['formType', 'symbol', 'filingDate', 'acceptedDate', 'finalLink']
    if not all(col in df.columns for col in required_cols):
        return pl.DataFrame()

    # Filter for 8-K filings only and parse columns (keep filing_date as timestamp)
    df_8k = df.filter(pl.col('formType') == '8-K')

    if len(df_8k) == 0:
        return pl.DataFrame()

    return df_8k.select(
        pl.col('symbol').alias('ticker'),
        pl.col('filingDate').str.to_datetime('%Y-%m-%d %H:%M:%S').alias('filing_date'),
        pl.col('acceptedDate').str.to_datetime('%Y-%m-%d %H:%M:%S').alias('accepted_date'),
        pl.col('finalLink').alias('final_link')
    )


def get_8k_filings_bulk(
    tickers: List[str],
    api_key: str,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    page: int = 0,
    limit: int = 200,
    max_workers: int = 3  # Reduced from 10 to avoid "too many open files"
) -> pl.DataFrame:
    """
    Get 8-K filings for multiple tickers in parallel
    Args:
        tickers: List of stock ticker symbols
        api_key: FMP API key
        start_date: Optional start date (YYYY-MM-DD format)
        end_date: Optional end date (YYYY-MM-DD format)
        page: Page number for pagination (default: 0)
        limit: Maximum number of filings per ticker per page (default: 200)
        max_workers: Maximum concurrent API requests (default: 3, reduced to avoid file descriptor limits)
    Returns:
        DataFrame with 8-K filings for all tickers
    """
    def fetch_ticker_8ks(ticker: str) -> pl.LazyFrame:
        try:
            df = get_8k_filings(ticker, api_key, start_date, end_date, page, limit)
            return df.lazy() if len(df) > 0 else None
        except Exception as e:
            print(f"Request failed for {ticker}: {e}")
            return None

    filing_data = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = [executor.submit(fetch_ticker_8ks, ticker) for ticker in tickers]
        for future in concurrent.futures.as_completed(futures):
            try:
                result = future.result()
                if result is not None:
                    filing_data.append(result)
            except Exception as e:
                print(f"Request failed: {e}")
                pass

    if not filing_data:
        return pl.DataFrame()

    return pl.concat(filing_data, how='diagonal').collect()
