#!/usr/bin/env python3
"""
SEC 10-K Pipeline - Orchestrator

Provides a simple interface for running the complete SEC 10-K pipeline:
1. Ingestion: Create metadata and download 10-K filings from SEC
2. Transformation: Chunk and enrich exhibits (done during upload) - ALL EXHIBITS IN PARALLEL
3. Upload: Upload enriched chunks to Morphik vector database

This module ties together ingestion.py, transformation.py, and upload.py.
"""

import os
from pathlib import Path
from typing import Optional, List

# Import pipeline modules
import sys
sys.path.insert(0, str(Path(__file__).parent.parent.parent))
from pipelines.sec_10k import ingestion, upload


def run_full_pipeline(
    fmp_api_key: str,
    start_date: str = '2025-01-01',
    end_date: str = '2025-12-31',
    tickers: Optional[List[str]] = None,
    limit: Optional[int] = None,
    max_concurrent_enrichment: int = 25,
    max_concurrent_uploads: int = 25,
    max_tokens: int = 1024,
    morphik_uri_override: Optional[str] = None,
    is_local: bool = True
) -> None:
    """
    Run the complete SEC 10-K pipeline from start to finish

    This is a convenience function that runs all three phases:
    1. Create metadata database (if needed)
    2. Download 10-K filings from SEC
    3. Upload to Morphik (includes parallel chunking and enrichment)

    Args:
        fmp_api_key: FMP API key for fetching SP500 constituents
        start_date: Starting date for filings (YYYY-MM-DD format, default: 2025-01-01)
        end_date: End date for filings (YYYY-MM-DD format, default: 2025-12-31)
        tickers: Optional list of tickers to process. If None, processes all SP500.
        limit: Optional limit on number of filings to upload
        max_concurrent_enrichment: Max concurrent API calls for enrichment (default: 25)
        max_concurrent_uploads: Max concurrent chunk uploads per filing (default: 25)
        max_tokens: Maximum tokens per chunk (default: 1024)
        morphik_uri_override: Morphik connection URI (defaults to env variable or None for local)
        is_local: If True, uses local Morphik instance (default: True)
    """
    print("="*80)
    print("SEC 10-K FULL PIPELINE")
    print("="*80)

    # Phase 1: Create metadata database (if needed)
    metadata_db = Path(__file__).parent / 'metadata.ddb'
    if not metadata_db.exists():
        print("\nPhase 1: Creating metadata database...")
        ingestion.create_metadata_table(
            api_key=fmp_api_key,
            start_date=start_date,
            end_date=end_date
        )
    else:
        print("\nPhase 1: Metadata database exists, skipping creation")

    # Phase 2: Download 10-K filings
    print("\nPhase 2: Downloading 10-K filings from SEC...")
    ingestion.download_bulk_10ks(
        tickers=tickers,
        skip_existing=True,
        max_workers=3
    )

    # Phase 3: Upload to Morphik (includes parallel chunking and enrichment)
    print("\nPhase 3: Uploading to Morphik...")
    upload.upload_10ks_sequential(
        tickers=tickers,
        limit=limit,
        skip_existing=True,
        max_concurrent_enrichment=max_concurrent_enrichment,
        max_concurrent_uploads=max_concurrent_uploads,
        max_tokens=max_tokens,
        morphik_uri_override=morphik_uri_override,
        is_local=is_local
    )

    print("\n" + "="*80)
    print("PIPELINE COMPLETE!")
    print("="*80)


def run_ingestion_only(
    fmp_api_key: str,
    start_date: str = '2025-01-01',
    end_date: str = '2025-12-31',
    tickers: Optional[List[str]] = None,
    skip_existing: bool = True
) -> None:
    """
    Run only the ingestion phase (create metadata + download filings)

    Useful for:
    - Initial data collection
    - Backfilling new filings
    - Recovering from download failures

    Args:
        fmp_api_key: FMP API key for fetching SP500 constituents
        start_date: Starting date for filings (YYYY-MM-DD format, default: 2025-01-01)
        end_date: End date for filings (YYYY-MM-DD format, default: 2025-12-31)
        tickers: Optional list of tickers to download. If None, downloads all.
        skip_existing: If True, skips filings already downloaded (default: True)
    """
    print("="*80)
    print("SEC 10-K INGESTION PHASE")
    print("="*80)

    # Create metadata database if needed
    metadata_db = Path(__file__).parent / 'metadata.ddb'
    if not metadata_db.exists():
        print("\nCreating metadata database...")
        ingestion.create_metadata_table(
            api_key=fmp_api_key,
            start_date=start_date,
            end_date=end_date
        )
    else:
        print("\nMetadata database exists, skipping creation")

    # Download filings
    print("\nDownloading 10-K filings from SEC...")
    ingestion.download_bulk_10ks(
        tickers=tickers,
        skip_existing=skip_existing,
        max_workers=3
    )

    print("\n" + "="*80)
    print("INGESTION COMPLETE!")
    print("="*80)


def run_upload_only(
    tickers: Optional[List[str]] = None,
    limit: Optional[int] = None,
    skip_existing: bool = True,
    max_concurrent_enrichment: int = 25,
    max_concurrent_uploads: int = 25,
    max_tokens: int = 1024,
    morphik_uri_override: Optional[str] = None,
    is_local: bool = True
) -> None:
    """
    Run only the upload phase (parallel chunking + enrichment + upload to Morphik)

    Useful for:
    - Re-uploading data with different chunking parameters
    - Uploading after ingestion is complete
    - Testing upload configuration

    Args:
        tickers: Optional list of tickers to upload. If None, uploads all pending.
        limit: Optional limit on number of filings to upload
        skip_existing: If True, skips filings already uploaded (default: True)
        max_concurrent_enrichment: Max concurrent API calls for enrichment (default: 25)
        max_concurrent_uploads: Max concurrent chunk uploads per filing (default: 25)
        max_tokens: Maximum tokens per chunk (default: 1024)
        morphik_uri_override: Morphik connection URI (defaults to env variable or None for local)
        is_local: If True, uses local Morphik instance (default: True)
    """
    print("="*80)
    print("SEC 10-K UPLOAD PHASE")
    print("="*80)

    upload.upload_10ks_sequential(
        tickers=tickers,
        limit=limit,
        skip_existing=skip_existing,
        max_concurrent_enrichment=max_concurrent_enrichment,
        max_concurrent_uploads=max_concurrent_uploads,
        max_tokens=max_tokens,
        morphik_uri_override=morphik_uri_override,
        is_local=is_local
    )

    print("\n" + "="*80)
    print("UPLOAD COMPLETE!")
    print("="*80)


def run_incremental_update(
    fmp_api_key: str,
    lookback_days: int = 14,
    max_concurrent_enrichment: int = 25,
    max_concurrent_uploads: int = 25,
    max_tokens: int = 1024,
    morphik_uri_override: Optional[str] = None,
    is_local: bool = True
) -> None:
    """
    Check for new 10-K filings and process them

    This is the main function for incremental updates (run daily/weekly).

    Steps:
    1. Check for new 10-K filings in the last N days
    2. Download any new filings
    3. Upload to Morphik

    Args:
        fmp_api_key: FMP API key for fetching SP500 constituents
        lookback_days: Number of days to look back for new filings (default: 14)
        max_concurrent_enrichment: Max concurrent API calls for enrichment (default: 25)
        max_concurrent_uploads: Max concurrent chunk uploads per filing (default: 25)
        max_tokens: Maximum tokens per chunk (default: 1024)
        morphik_uri_override: Morphik connection URI (defaults to env variable or None for local)
        is_local: If True, uses local Morphik instance (default: True)
    """
    print("="*80)
    print("SEC 10-K INCREMENTAL UPDATE")
    print("="*80)

    # Step 1: Check for new filings
    print(f"\nStep 1: Checking for new 10-K filings (last {lookback_days} days)...")
    ingestion.check_new_10ks(
        api_key=fmp_api_key,
        lookback_days=lookback_days
    )

    # Step 2: Download new filings
    print("\nStep 2: Downloading new filings...")
    ingestion.download_bulk_10ks(
        tickers=None,  # Download all pending
        skip_existing=True,
        max_workers=3
    )

    # Step 3: Upload to Morphik
    print("\nStep 3: Uploading to Morphik...")
    upload.upload_10ks_sequential(
        tickers=None,  # Upload all pending
        limit=None,
        skip_existing=True,
        max_concurrent_enrichment=max_concurrent_enrichment,
        max_concurrent_uploads=max_concurrent_uploads,
        max_tokens=max_tokens,
        morphik_uri_override=morphik_uri_override,
        is_local=is_local
    )

    print("\n" + "="*80)
    print("INCREMENTAL UPDATE COMPLETE!")
    print("="*80)


def retry_failed_downloads() -> None:
    """
    Retry downloading 10-K filings that previously failed

    Useful for:
    - Recovering from network issues
    - Retrying after SEC rate limit errors
    - Cleaning up failed downloads
    """
    print("="*80)
    print("RETRYING FAILED DOWNLOADS")
    print("="*80)

    ingestion.retry_failed_downloads(
        tickers=None,
        max_workers=3
    )

    print("\n" + "="*80)
    print("RETRY COMPLETE!")
    print("="*80)


def delete_and_reupload_ticker(
    ticker: str,
    max_concurrent_enrichment: int = 25,
    max_concurrent_uploads: int = 25,
    max_tokens: int = 1024,
    morphik_uri_override: Optional[str] = None,
    is_local: bool = True,
    dry_run: bool = False
) -> None:
    """
    Delete all documents for a ticker from Morphik and re-upload them

    Useful for:
    - Fixing upload errors
    - Re-uploading with different chunking parameters
    - Refreshing data for specific companies

    Args:
        ticker: Stock ticker symbol to delete and re-upload
        max_concurrent_enrichment: Max concurrent API calls for enrichment (default: 25)
        max_concurrent_uploads: Max concurrent chunk uploads per filing (default: 25)
        max_tokens: Maximum tokens per chunk (default: 1024)
        morphik_uri_override: Morphik connection URI (defaults to env variable or None for local)
        is_local: If True, uses local Morphik instance (default: True)
        dry_run: If True, only shows what would be deleted without actually deleting
    """
    from morphik import Morphik

    print("="*80)
    print(f"DELETE AND REUPLOAD: {ticker}")
    print("="*80)

    # Initialize Morphik client
    morphik_uri = os.getenv('MORPHIK_URI', None)
    uri = morphik_uri_override if morphik_uri_override is not None else morphik_uri
    morphik_kwargs = {'is_local': is_local}
    if uri is not None:
        morphik_kwargs['uri'] = uri

    with Morphik(**morphik_kwargs) as morphik:
        # Delete existing documents
        print(f"\nStep 1: Deleting existing documents for {ticker}...")
        delete_result = upload.delete_ticker_documents(
            ticker=ticker,
            morphik=morphik,
            dry_run=dry_run
        )

        if dry_run:
            print("\nDry run complete - no actual deletions performed")
            return

        if not delete_result['success']:
            print(f"ERROR: Failed to delete documents: {delete_result.get('error')}")
            return

        # Re-upload
        print(f"\nStep 2: Re-uploading {ticker} filings...")
        upload.upload_10ks_sequential(
            tickers=[ticker],
            limit=None,
            skip_existing=False,  # Re-upload even if previously uploaded
            max_concurrent_enrichment=max_concurrent_enrichment,
            max_concurrent_uploads=max_concurrent_uploads,
            max_tokens=max_tokens,
            morphik_uri_override=morphik_uri_override,
            is_local=is_local
        )

    print("\n" + "="*80)
    print(f"DELETE AND REUPLOAD COMPLETE: {ticker}")
    print("="*80)


########################################################################
## Example Usage (uncomment to run)
########################################################################
#
# if __name__ == "__main__":
#     import os
#     from dotenv import load_dotenv
#     load_dotenv()
#
#     fmp_api_key = os.getenv('FMP_API_KEY')
#
#     # Example 1: Run full pipeline for a single ticker
#     run_full_pipeline(
#         fmp_api_key=fmp_api_key,
#         tickers=['AAPL'],
#         limit=3
#     )
#
#     # Example 2: Run ingestion only
#     run_ingestion_only(
#         fmp_api_key=fmp_api_key,
#         tickers=['MSFT', 'GOOGL']
#     )
#
#     # Example 3: Run upload only (after ingestion is complete)
#     run_upload_only(
#         tickers=['AAPL'],
#         limit=3,
#         max_tokens=1024
#     )
#
#     # Example 4: Incremental update (check for new filings)
#     run_incremental_update(
#         fmp_api_key=fmp_api_key,
#         lookback_days=14
#     )
#
#     # Example 5: Retry failed downloads
#     retry_failed_downloads()
#
#     # Example 6: Delete and re-upload a ticker
#     delete_and_reupload_ticker(
#         ticker='AAPL',
#         max_tokens=1024,
#         dry_run=True  # Preview deletions first
#     )
#
