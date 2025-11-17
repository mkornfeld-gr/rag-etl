"""
Earnings Transcripts Pipeline - Upload

Handles:
- Uploading transcripts to Morphik vector database
- Managing upload status in metadata
- Handling retries and failures
- Deleting and re-uploading failed transcripts

Uses shared Morphik client utilities and metadata management.
"""
import os
import time
from pathlib import Path
from typing import List, Dict, Any, Optional
from morphik import Morphik

# Import shared utilities and pipeline modules
import sys
sys.path.insert(0, str(Path(__file__).parent.parent.parent))
from shared import morphik_client, metadata_manager
from pipelines.earnings_transcripts import transformation

# Configuration
TIMEZONE = 'US/Eastern'
project_root = os.getenv('PROJECT_ROOT')
if not project_root:
    # Compute project root from this file's location
    # This file is at: PROJECT_ROOT/pipelines/earnings_transcripts/upload.py
    project_root = str(Path(__file__).parent.parent.parent)
morphik_uri = os.getenv('MORPHIK_URI', None)

# Pipeline paths
PIPELINE_DIR = Path(project_root) / 'pipelines' / 'earnings_transcripts'
METADATA_DB_PATH = str(PIPELINE_DIR / 'metadata.ddb')

# Folder organization for Morphik
EARNINGS_TRANSCRIPTS_FOLDER = "earnings_transcripts"


def upload_single_transcript(
    transcript_path: str,
    morphik: Morphik,
    max_concurrent_enrichment: int = 30,
    max_concurrent_uploads: int = 5,
    delay_between_chunks: float = 0.1
) -> Dict[str, Any]:
    """
    Process and upload a single earnings transcript to Morphik

    Processes one transcript completely through:
    1. Chunking and enrichment
    2. Parallel upload of chunks
    3. Metadata update

    Args:
        transcript_path: Path to the transcript file
        morphik: Morphik client instance
        max_concurrent_enrichment: Max concurrent API calls for enrichment (default: 30)
        max_concurrent_uploads: Max concurrent chunk uploads (default: 5)
        delay_between_chunks: Delay in seconds between chunk uploads (default: 0.1s)

    Returns:
        Dictionary with upload results
    """
    try:
        print(f"\n{'='*60}")
        print(f"Processing: {transcript_path}")
        print(f"{'='*60}")

        # Get metadata from database
        safe_path = transcript_path.replace("'", "''")
        metadata_df = metadata_manager.query_metadata(
            METADATA_DB_PATH,
            f"SELECT * FROM metadata WHERE transcript_path = '{safe_path}'"
        )

        if len(metadata_df) == 0:
            error_msg = 'Transcript not found in metadata database'
            print(f"Error: {error_msg}")
            return {
                'success': False,
                'transcript_path': transcript_path,
                'error': error_msg
            }

        record = metadata_df.row(0, named=True)
        ticker = record['ticker']

        # Step 1: Chunk and enrich document
        print(f"Step 1: Chunking and enriching {ticker} transcript...")
        chunks = transformation.prepare_transcript(
            transcript_path=transcript_path,
            ticker=record['ticker'],
            company_name=record['name'],
            sector=record['sector'],
            transcript_date=record['transcript_date'].isoformat() if record['transcript_date'] else None,
            transcript_year=record['transcript_year'],
            transcript_quarter=record['transcript_quarter'],
            fiscal_year=record['fiscal_year'],
            fiscal_quarter=record['fiscal_quarter'],
            max_concurrent=max_concurrent_enrichment
        )

        print(f"Ready to upload {len(chunks)} chunks")

        # Step 2: Upload to Morphik with parallel chunk uploads
        print(f"Step 2: Uploading chunks to Morphik (max {max_concurrent_uploads} concurrent)...")

        # Create/get folder for earnings transcripts
        folder = morphik_client.get_or_create_folder(morphik, EARNINGS_TRANSCRIPTS_FOLDER)

        # Upload chunks in parallel
        transcript_date = record['transcript_date'].isoformat() if record['transcript_date'] else "unknown"
        filename_prefix = f"{ticker}_{transcript_date}"

        upload_result = morphik_client.upload_chunks_parallel(
            folder=folder,
            chunks=chunks,
            filename_prefix=filename_prefix,
            max_workers=max_concurrent_uploads,
            delay_between_chunks=delay_between_chunks,
            use_colpali=False
        )

        success = upload_result['success']
        chunks_uploaded = upload_result['chunks_uploaded']
        errors = upload_result['errors']

        if success:
            print(f"Successfully uploaded {ticker}: {chunks_uploaded}/{len(chunks)} chunks")
        else:
            print(f"Partially uploaded {ticker}: {chunks_uploaded}/{len(chunks)} chunks ({len(errors)} errors)")

        # Step 3: Update metadata
        print("Step 3: Updating metadata.ddb...")
        if success:
            metadata_manager.update_upload_success(
                METADATA_DB_PATH,
                transcript_path,
                identifier_column='transcript_path',
                timezone=TIMEZONE
            )
        else:
            metadata_manager.update_upload_failure(
                METADATA_DB_PATH,
                transcript_path,
                ' | '.join(errors),
                identifier_column='transcript_path',
                timezone=TIMEZONE
            )

        return {
            'success': success,
            'transcript_path': transcript_path,
            'ticker': ticker,
            'total_chunks': len(chunks),
            'chunks_uploaded': chunks_uploaded,
            'errors': errors if errors else None
        }

    except Exception as e:
        error_msg = str(e)
        print(f"Failed to process {transcript_path}: {error_msg}")
        print(f"Updating metadata.ddb with error...")
        metadata_manager.update_upload_failure(
            METADATA_DB_PATH,
            transcript_path,
            error_msg,
            identifier_column='transcript_path',
            timezone=TIMEZONE
        )
        return {
            'success': False,
            'transcript_path': transcript_path,
            'error': error_msg
        }


def upload_transcripts_sequential(
    tickers: Optional[List[str]] = None,
    limit: Optional[int] = None,
    skip_existing: bool = True,
    max_concurrent_enrichment: int = 25,
    max_concurrent_uploads: int = 25,
    delay_between_chunks: float = 0.1,
    delay_between_transcripts: float = 0.5,
    morphik_uri_override: Optional[str] = None,
    is_local: bool = True
) -> None:
    """
    Upload earnings transcripts to Morphik one at a time (sequential processing)

    Updates metadata.ddb after each transcript upload.
    Within each transcript, chunks are uploaded in parallel for better performance.

    Args:
        tickers: Optional list of tickers to upload. If None, uploads all pending.
        limit: Optional limit on number of transcripts to upload
        skip_existing: If True, skips transcripts already uploaded (default: True)
        max_concurrent_enrichment: Max concurrent API calls for enrichment (default: 25)
        max_concurrent_uploads: Max concurrent chunk uploads per transcript (default: 25)
        delay_between_chunks: Delay in seconds between chunk uploads (default: 0.1s)
        delay_between_transcripts: Delay in seconds between transcripts (default: 0.5s)
        morphik_uri_override: Morphik connection URI (defaults to env variable or None for local)
        is_local: If True, uses local Morphik instance (default: True)
    """
    # Build query for pending transcripts
    query = 'SELECT * FROM metadata WHERE download_timestamp IS NOT NULL'
    if skip_existing:
        query += ' AND upload_timestamp IS NULL'
    if tickers:
        ticker_list = "', '".join(tickers)
        query += f" AND ticker IN ('{ticker_list}')"
    if limit:
        query += f" LIMIT {limit}"

    df_pending = metadata_manager.query_metadata(METADATA_DB_PATH, query)

    if len(df_pending) == 0:
        print("No transcripts to upload.")
        return

    print(f"\n{'='*60}")
    print(f"Starting Sequential Upload Process")
    print(f"Found {len(df_pending)} transcripts to upload")
    print(f"Processing one transcript at a time...")
    print(f"metadata.ddb will be updated after each transcript")
    print(f"{'='*60}\n")

    # Process each transcript sequentially
    results = []

    # Initialize Morphik client
    uri = morphik_uri_override if morphik_uri_override is not None else morphik_uri
    morphik_kwargs = {'is_local': is_local}
    if uri is not None:
        morphik_kwargs['uri'] = uri

    with Morphik(**morphik_kwargs) as morphik:
        for idx, path in enumerate(df_pending['transcript_path'].to_list(), 1):
            print(f"\nTranscript {idx}/{len(df_pending)}")
            result = upload_single_transcript(
                path,
                morphik,
                max_concurrent_enrichment=max_concurrent_enrichment,
                max_concurrent_uploads=max_concurrent_uploads,
                delay_between_chunks=delay_between_chunks
            )
            results.append(result)

            # Delay between transcripts to avoid rate limiting
            if idx < len(df_pending) and delay_between_transcripts > 0:
                print(f"Waiting {delay_between_transcripts}s before next transcript...")
                time.sleep(delay_between_transcripts)

    # Print final summary
    import polars as pl
    df_results = pl.DataFrame(results)
    successful = df_results.filter(pl.col('success')).shape[0]
    failed = len(results) - successful
    total_chunks = df_results.filter(pl.col('success')).select(pl.col('chunks_uploaded').sum()).item() if successful > 0 else 0

    print(f"\n{'='*60}")
    print(f"Upload Summary:")
    print(f"  Transcripts processed: {len(results)}")
    print(f"  Successful: {successful}")
    print(f"  Failed: {failed}")
    print(f"  Total chunks uploaded: {total_chunks}")
    print(f"  metadata.ddb has been updated for all transcripts")
    print(f"{'='*60}")


def delete_ticker_documents(
    ticker: str,
    morphik: Morphik,
    dry_run: bool = False
) -> Dict[str, Any]:
    """
    Delete all documents/chunks for a given ticker from Morphik and update metadata

    Useful for re-uploading transcripts that failed or need to be refreshed.

    Args:
        ticker: Stock ticker symbol to delete documents for
        morphik: Morphik client instance
        dry_run: If True, only shows what would be deleted without actually deleting

    Returns:
        Dictionary with deletion results
    """
    try:
        print(f"\n{'='*60}")
        print(f"Deleting documents for ticker: {ticker}")
        if dry_run:
            print("DRY RUN - No actual deletions will occur")
        print(f"{'='*60}")

        # Get all transcripts for this ticker from metadata
        safe_ticker = ticker.replace("'", "''")
        query = f"""
            SELECT ticker, transcript_date, transcript_path, upload_timestamp
            FROM metadata
            WHERE ticker = '{safe_ticker}'
            AND upload_timestamp IS NOT NULL
        """
        df_transcripts = metadata_manager.query_metadata(METADATA_DB_PATH, query)

        if len(df_transcripts) == 0:
            print(f"No uploaded transcripts found for {ticker}")
            return {
                'success': True,
                'ticker': ticker,
                'transcripts_found': 0,
                'documents_deleted': 0
            }

        print(f"Found {len(df_transcripts)} uploaded transcripts for {ticker}")

        # Get folder
        folder = morphik_client.get_or_create_folder(morphik, EARNINGS_TRANSCRIPTS_FOLDER)

        documents_deleted = 0

        # For each transcript, delete all its chunks
        for row in df_transcripts.iter_rows(named=True):
            transcript_date = row["transcript_date"].isoformat() if row["transcript_date"] else "unknown"
            print(f"  Processing {ticker} transcript from {transcript_date}...")

            filename_prefix = f"{ticker}_{transcript_date}"
            delete_result = morphik_client.delete_documents_by_prefix(
                folder,
                filename_prefix,
                dry_run=dry_run
            )

            documents_deleted += delete_result['documents_deleted']
            print(f"    Deleted {delete_result['documents_deleted']} chunks")

        # Update metadata to mark transcripts as deleted
        if not dry_run:
            print(f"\nUpdating metadata.ddb...")
            import duckdb
            con = duckdb.connect(METADATA_DB_PATH)
            con.execute(f"""
                UPDATE metadata
                SET deleted_timestamp = '{metadata_manager.get_current_timestamp(TIMEZONE).isoformat()}',
                    upload_timestamp = NULL,
                    last_updated = '{metadata_manager.get_current_timestamp(TIMEZONE).isoformat()}'
                WHERE ticker = '{safe_ticker}'
                AND upload_timestamp IS NOT NULL
            """)
            con.close()
            print(f"Updated metadata.ddb: set deleted_timestamp, cleared upload_timestamp")

        result = {
            'success': True,
            'ticker': ticker,
            'transcripts_found': len(df_transcripts),
            'documents_deleted': documents_deleted,
        }

        print(f"\nSuccessfully deleted {documents_deleted} documents for {ticker}")
        return result

    except Exception as e:
        error_msg = str(e)
        print(f"ERROR: Failed to delete documents for {ticker}: {error_msg}")
        return {
            'success': False,
            'ticker': ticker,
            'error': error_msg
        }
