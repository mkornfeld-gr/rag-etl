"""
Earnings Transcripts Pipeline - Orchestrator

Main entry point for the earnings transcripts pipeline.
Provides high-level functions that orchestrate the full pipeline:
- Initial setup and backfill
- Incremental updates (check for new + download + upload)
- Manual operations

This is what you should import and use in scripts or from the CLI.
"""

import os
from dotenv import load_dotenv
import sys
from pathlib import Path
from typing import Optional, List

# Add project root to path for absolute imports
project_root = Path(__file__).parent.parent.parent
sys.path.insert(0, str(project_root))
load_dotenv()

# Import pipeline modules (absolute imports for REPL compatibility)
from pipelines.earnings_transcripts import ingestion, upload


def _get_fmp_api_key() -> str:
    """Get FMP API key from environment, raise error if not found"""
    api_key = os.getenv('FMP_API_KEY')
    if not api_key:
        raise ValueError("FMP_API_KEY environment variable is required")
    return api_key


########################################################################
## Initial Setup
########################################################################

def setup_pipeline() -> None:
    """
    Initial setup: Create metadata database with all SP500 transcripts
    Run this once to initialize the pipeline.
    This creates the metadata.ddb file with all historical transcript information.
    """
    print("="*60)
    print("EARNINGS TRANSCRIPTS PIPELINE - INITIAL SETUP")
    print("="*60)
    ingestion.create_metadata_table(_get_fmp_api_key())
    print("\n✓ Pipeline setup complete!")
    print("Next steps:")
    print("  1. Run backfill() to download historical transcripts")
    print("  2. Run upload_all() to upload to Morphik")


########################################################################
## Backfill Operations
########################################################################

def backfill(
    tickers: Optional[List[str]] = None,
    max_workers: int = 10
) -> None:
    """
    Backfill: Download all historical transcripts
    Args:
        tickers: Optional list of specific tickers to backfill. If None, downloads all.
        max_workers: Maximum concurrent downloads (default: 10)
    """
    print("="*60)
    print("EARNINGS TRANSCRIPTS PIPELINE - BACKFILL")
    print("="*60)
    ingestion.download_bulk_transcripts(
        _get_fmp_api_key(),
        tickers=tickers,
        skip_existing=True,
        max_workers=max_workers
    )
    print("\n✓ Backfill complete!")


def upload_all(
    tickers: Optional[List[str]] = None,
    limit: Optional[int] = None,
    max_concurrent_enrichment: int = 30,
    max_concurrent_uploads: int = 5
) -> None:
    """
    Upload all downloaded transcripts to Morphik
    Args:
        tickers: Optional list of specific tickers to upload. If None, uploads all pending.
        limit: Optional limit on number of transcripts to upload
        max_concurrent_enrichment: Max concurrent API calls for enrichment (default: 30)
        max_concurrent_uploads: Max concurrent chunk uploads per transcript (default: 5)
    """
    print("="*60)
    print("EARNINGS TRANSCRIPTS PIPELINE - UPLOAD ALL")
    print("="*60)
    upload.upload_transcripts_sequential(
        tickers=tickers,
        limit=limit,
        skip_existing=True,
        max_concurrent_enrichment=max_concurrent_enrichment,
        max_concurrent_uploads=max_concurrent_uploads
    )
    print("\n✓ Upload complete!")


########################################################################
## Incremental Update (Main Pipeline Flow)
########################################################################

def run_incremental_update(
    max_concurrent_enrichment: int = 25,
    max_concurrent_uploads: int = 25
) -> None:
    """
    Incremental update: Check for new transcripts, download, and upload
    This is the main pipeline function you should run regularly (e.g., daily/weekly).
    It will:
    1. Check FMP API for new earnings transcripts
    2. Download any new transcripts found
    3. Upload new transcripts to Morphik
    Args:
        max_concurrent_enrichment: Max concurrent API calls for enrichment (default: 30)
        max_concurrent_uploads: Max concurrent chunk uploads per transcript (default: 5)
    """
    print("="*60)
    print("EARNINGS TRANSCRIPTS PIPELINE - INCREMENTAL UPDATE")
    print("="*60)
    # Step 1: Check for new transcripts
    print("\nStep 1: Checking for new transcripts...")
    ingestion.check_new_transcripts(_get_fmp_api_key())
    # Step 2: Upload any pending transcripts (new or previously failed)
    print("\nStep 2: Uploading pending transcripts...")
    upload.upload_transcripts_sequential(
        skip_existing=True,
        max_concurrent_enrichment=max_concurrent_enrichment,
        max_concurrent_uploads=max_concurrent_uploads
    )
    print("\n✓ Incremental update complete!")


########################################################################
## Manual Operations
########################################################################

def add_ticker(ticker: str, download: bool = True, upload_transcript: bool = True) -> None:
    """
    Add a new ticker to the pipeline

    Args:
        ticker: Stock ticker symbol to add
        download: If True, download transcripts immediately (default: True)
        upload_transcript: If True, upload transcripts immediately (default: True)
    """
    print(f"Adding ticker: {ticker}")

    api_key = _get_fmp_api_key()

    # Add to metadata
    ingestion.add_new_ticker(ticker, api_key)

    # Download if requested
    if download:
        print(f"\nDownloading transcripts for {ticker}...")
        ingestion.download_bulk_transcripts(
            api_key,
            tickers=[ticker],
            skip_existing=False
        )

    # Upload if requested
    if upload_transcript:
        print(f"\nUploading transcripts for {ticker}...")
        upload.upload_transcripts_sequential(
            tickers=[ticker],
            skip_existing=False
        )

    print(f"\n✓ Ticker {ticker} added successfully!")


def retry_failed_uploads(
    max_concurrent_enrichment: int = 30,
    max_concurrent_uploads: int = 5
) -> None:
    """
    Retry all failed uploads

    Finds all transcripts with errors and attempts to re-upload them.

    Args:
        max_concurrent_enrichment: Max concurrent API calls for enrichment (default: 30)
        max_concurrent_uploads: Max concurrent chunk uploads per transcript (default: 5)
    """
    print("="*60)
    print("EARNINGS TRANSCRIPTS PIPELINE - RETRY FAILED UPLOADS")
    print("="*60)

    # Query for failed transcripts
    from shared import metadata_manager
    query = """
        SELECT transcript_path
        FROM metadata
        WHERE errors IS NOT NULL
        AND download_timestamp IS NOT NULL
        ORDER BY last_updated DESC
    """
    df_failed = metadata_manager.query_metadata(ingestion.METADATA_DB_PATH, query)

    if len(df_failed) == 0:
        print("No failed uploads found.")
        return

    print(f"Found {len(df_failed)} failed uploads")
    print("Retrying...")

    # The upload function will skip successfully uploaded transcripts
    # and only process those with errors
    upload.upload_transcripts_sequential(
        skip_existing=False,  # Don't skip - we want to retry failures
        max_concurrent_enrichment=max_concurrent_enrichment,
        max_concurrent_uploads=max_concurrent_uploads
    )

    print("\n✓ Retry complete!")


########################################################################
## Example Usage
########################################################################

if __name__ == "__main__":
    # Example: Initial setup (run once)
    # setup_pipeline()

    # Example: Backfill historical data
    # backfill()

    # Example: Upload all downloaded transcripts
    # upload_all(limit=5)  # Test with 5 transcripts first

    # Example: Incremental update (run regularly)
    # run_incremental_update()

    # Example: Add a specific ticker
    # add_ticker('NVDA')

    # Example: Retry failed uploads
    # retry_failed_uploads()

    pass
