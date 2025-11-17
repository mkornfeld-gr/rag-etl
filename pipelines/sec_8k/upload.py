"""
SEC 8-K Pipeline - Upload

Handles:
- Uploading 8-K exhibits to Morphik vector database
- Managing upload status in metadata
- Handling retries and failures
- Deleting and re-uploading failed filings

Uses shared Morphik client utilities and metadata management.
"""
import os
from dotenv import load_dotenv
import time
import json
from pathlib import Path
from typing import List, Dict, Any, Optional
from morphik import Morphik

load_dotenv()
# Import shared utilities and pipeline modules
import sys
sys.path.insert(0, str(Path(__file__).parent.parent.parent))
from shared import morphik_client, metadata_manager
from pipelines.sec_8k import transformation

# Configuration
TIMEZONE = 'US/Eastern'
project_root = os.getenv('PROJECT_ROOT')
if not project_root:
    # Compute project root from this file's location
    # This file is at: PROJECT_ROOT/pipelines/sec_8k/upload.py
    project_root = str(Path(__file__).parent.parent.parent)
morphik_uri = os.getenv('MORPHIK_URI', None)

# Pipeline paths
PIPELINE_DIR = Path(project_root) / 'pipelines' / 'sec_8k'
METADATA_DB_PATH = str(PIPELINE_DIR / 'metadata.ddb')

# Folder organization for Morphik
SEC_8K_FOLDER = "sec_8k"


def upload_single_8k(
    filing_path: str,
    morphik: Morphik,
    max_concurrent_enrichment: int = 30,
    max_concurrent_uploads: int = 5,
    max_tokens: int = 1024,
    delay_between_chunks: float = 0.1
) -> Dict[str, Any]:
    """
    Process and upload a single 8-K filing to Morphik

    Processes one 8-K filing completely through:
    1. Chunking and enrichment of all exhibits
    2. Parallel upload of chunks
    3. Metadata update

    Args:
        filing_path: Path to the main.md file of the filing
        morphik: Morphik client instance
        max_concurrent_enrichment: Max concurrent API calls for enrichment (default: 30)
        max_concurrent_uploads: Max concurrent chunk uploads (default: 5)
        max_tokens: Maximum tokens per chunk (default: 1024)
        delay_between_chunks: Delay in seconds between chunk uploads (default: 0.1s)

    Returns:
        Dictionary with upload results
    """
    try:
        filing_path = Path(filing_path)
        filing_dir = filing_path.parent

        print(f"\n{'='*60}")
        print(f"Processing: {filing_dir}")
        print(f"{'='*60}")

        # Get metadata from database
        safe_path = str(filing_path).replace("'", "''")
        metadata_df = metadata_manager.query_metadata(
            METADATA_DB_PATH,
            f"SELECT * FROM metadata WHERE file_path = '{safe_path}'"
        )

        if len(metadata_df) == 0:
            error_msg = 'Filing not found in metadata database'
            print(f"Error: {error_msg}")
            return {
                'success': False,
                'filing_path': str(filing_path),
                'error': error_msg
            }

        record = metadata_df.row(0, named=True)
        ticker = record['ticker']
        filing_date = record['filing_date'].isoformat() if record['filing_date'] else "unknown"

        # Parse eight_k_items from JSON
        eight_k_items = json.loads(record['eight_k_items']) if record['eight_k_items'] else []

        # Step 1: Chunk and enrich all exhibits
        print(f"Step 1: Chunking and enriching {ticker} 8-K exhibits...")
        exhibits_chunks = transformation.prepare_8k_filing(
            filing_dir=str(filing_dir),
            ticker=ticker,
            company_name=record['name'],
            sector=record['sector'],
            filing_date=filing_date,
            accession_number=record['accession_number'],
            eight_k_items=eight_k_items,
            max_concurrent=max_concurrent_enrichment,
            max_tokens=max_tokens
        )

        # Flatten all chunks from all exhibits and compute filenames
        # Note: filename is stored by Morphik automatically, not in metadata
        all_chunks = []
        accession_short = record['accession_number'].replace('-', '')[-8:] if record['accession_number'] else "unknown"

        for exhibit_name, chunks in exhibits_chunks.items():
            # Get exhibit stem (e.g., "main", "pr_1", "item_5.02")
            exhibit_stem = Path(exhibit_name).stem

            # Store filename in chunk for morphik_client to use (but not in metadata)
            for chunk in chunks:
                chunk_index = chunk['metadata']['chunk_index']
                filename = f"{ticker}_{filing_date}_{accession_short}_{exhibit_stem}_{chunk_index}.txt"
                # Store filename at top level (not in metadata) for upload function
                chunk['_filename'] = filename
                all_chunks.append(chunk)

        print(f"Ready to upload {len(all_chunks)} chunks from {len(exhibits_chunks)} exhibits")

        # Step 2: Upload to Morphik with parallel chunk uploads
        print(f"Step 2: Uploading chunks to Morphik (max {max_concurrent_uploads} concurrent)...")

        # Create/get folder for SEC 8-Ks
        folder = morphik_client.get_or_create_folder(morphik, SEC_8K_FOLDER)

        # Upload chunks in parallel
        # Use ticker_date_accession as prefix to keep related exhibits together
        filename_prefix = f"{ticker}_{filing_date}_{accession_short}"

        upload_result = morphik_client.upload_chunks_parallel(
            folder=folder,
            chunks=all_chunks,
            filename_prefix=filename_prefix,
            max_workers=max_concurrent_uploads,
            delay_between_chunks=delay_between_chunks,
            use_colpali=False
        )

        success = upload_result['success']
        chunks_uploaded = upload_result['chunks_uploaded']
        errors = upload_result['errors']

        if success:
            print(f"Successfully uploaded {ticker}: {chunks_uploaded}/{len(all_chunks)} chunks")
        else:
            print(f"Partially uploaded {ticker}: {chunks_uploaded}/{len(all_chunks)} chunks ({len(errors)} errors)")

        # Step 3: Update metadata
        print("Step 3: Updating metadata.ddb...")
        if success:
            metadata_manager.update_upload_success(
                METADATA_DB_PATH,
                str(filing_path),
                identifier_column='file_path',
                timezone=TIMEZONE
            )
        else:
            metadata_manager.update_upload_failure(
                METADATA_DB_PATH,
                str(filing_path),
                ' | '.join(errors),
                identifier_column='file_path',
                timezone=TIMEZONE
            )

        return {
            'success': success,
            'filing_path': str(filing_path),
            'ticker': ticker,
            'filing_date': filing_date,
            'total_chunks': len(all_chunks),
            'chunks_uploaded': chunks_uploaded,
            'errors': errors if errors else None
        }

    except Exception as e:
        error_msg = str(e)
        print(f"Failed to process {filing_path}: {error_msg}")
        print(f"Updating metadata.ddb with error...")
        metadata_manager.update_upload_failure(
            METADATA_DB_PATH,
            str(filing_path),
            error_msg,
            identifier_column='file_path',
            timezone=TIMEZONE
        )
        return {
            'success': False,
            'filing_path': str(filing_path),
            'error': error_msg
        }


def upload_8ks_sequential(
    tickers: Optional[List[str]] = None,
    limit: Optional[int] = None,
    skip_existing: bool = True,
    max_concurrent_enrichment: int = 25,
    max_concurrent_uploads: int = 25,
    max_tokens: int = 1024,
    delay_between_chunks: float = 0.1,
    delay_between_filings: float = 0.5,
    morphik_uri_override: Optional[str] = None,
    is_local: bool = True
) -> None:
    """
    Upload 8-K filings to Morphik one at a time (sequential processing)

    Updates metadata.ddb after each filing upload.
    Within each filing, chunks are uploaded in parallel for better performance.

    Args:
        tickers: Optional list of tickers to upload. If None, uploads all pending.
        limit: Optional limit on number of filings to upload
        skip_existing: If True, skips filings already uploaded (default: True)
        max_concurrent_enrichment: Max concurrent API calls for enrichment (default: 25)
        max_concurrent_uploads: Max concurrent chunk uploads per filing (default: 25)
        max_tokens: Maximum tokens per chunk (default: 1024)
        delay_between_chunks: Delay in seconds between chunk uploads (default: 0.1s)
        delay_between_filings: Delay in seconds between filings (default: 0.5s)
        morphik_uri_override: Morphik connection URI (defaults to env variable or None for local)
        is_local: If True, uses local Morphik instance (default: True)
    """
    # Build query for pending filings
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
        print("No 8-K filings to upload.")
        return
    print(f"\n{'='*60}")
    print(f"Starting Sequential Upload Process")
    print(f"Found {len(df_pending)} 8-K filings to upload")
    print(f"Processing one filing at a time...")
    print(f"metadata.ddb will be updated after each filing")
    print(f"{'='*60}\n")
    # Process each filing sequentially
    results = []
    # Initialize Morphik client
    uri = morphik_uri_override if morphik_uri_override is not None else morphik_uri
    morphik_kwargs = {'is_local': is_local}
    if uri is not None:
        morphik_kwargs['uri'] = uri
    with Morphik(**morphik_kwargs) as morphik:
        for idx, path in enumerate(df_pending['file_path'].to_list(), 1):
            print(f"\nFiling {idx}/{len(df_pending)}")
            result = upload_single_8k(
                path,
                morphik,
                max_concurrent_enrichment=max_concurrent_enrichment,
                max_concurrent_uploads=max_concurrent_uploads,
                max_tokens=max_tokens,
                delay_between_chunks=delay_between_chunks
            )
            results.append(result)
            # Delay between filings to avoid rate limiting
            if idx < len(df_pending) and delay_between_filings > 0:
                print(f"Waiting {delay_between_filings}s before next filing...")
                time.sleep(delay_between_filings)
    # Print final summary
    import polars as pl
    df_results = pl.DataFrame(results)
    successful = df_results.filter(pl.col('success')).shape[0]
    failed = len(results) - successful
    total_chunks = df_results.filter(pl.col('success')).select(pl.col('chunks_uploaded').sum()).item() if successful > 0 else 0
    print(f"\n{'='*60}")
    print(f"Upload Summary:")
    print(f"  Filings processed: {len(results)}")
    print(f"  Successful: {successful}")
    print(f"  Failed: {failed}")
    print(f"  Total chunks uploaded: {total_chunks}")
    print(f"  metadata.ddb has been updated for all filings")
    print(f"{'='*60}")


def delete_ticker_documents(
    ticker: str,
    morphik: Morphik,
    dry_run: bool = False
) -> Dict[str, Any]:
    """
    Delete all 8-K documents/chunks for a given ticker from Morphik and update metadata

    Useful for re-uploading filings that failed or need to be refreshed.

    Args:
        ticker: Stock ticker symbol to delete documents for
        morphik: Morphik client instance
        dry_run: If True, only shows what would be deleted without actually deleting

    Returns:
        Dictionary with deletion results
    """
    try:
        print(f"\n{'='*60}")
        print(f"Deleting 8-K documents for ticker: {ticker}")
        if dry_run:
            print("DRY RUN - No actual deletions will occur")
        print(f"{'='*60}")

        # Get all filings for this ticker from metadata
        safe_ticker = ticker.replace("'", "''")
        query = f"""
            SELECT ticker, filing_date, file_path, upload_timestamp
            FROM metadata
            WHERE ticker = '{safe_ticker}'
            AND upload_timestamp IS NOT NULL
        """
        df_filings = metadata_manager.query_metadata(METADATA_DB_PATH, query)

        if len(df_filings) == 0:
            print(f"No uploaded filings found for {ticker}")
            return {
                'success': True,
                'ticker': ticker,
                'filings_found': 0,
                'documents_deleted': 0
            }

        print(f"Found {len(df_filings)} uploaded filings for {ticker}")

        # Get folder
        folder = morphik_client.get_or_create_folder(morphik, SEC_8K_FOLDER)

        documents_deleted = 0

        # For each filing, delete all its chunks
        for row in df_filings.iter_rows(named=True):
            filing_date = row["filing_date"].isoformat() if row["filing_date"] else "unknown"
            print(f"  Processing {ticker} filing from {filing_date}...")

            # Match the filename prefix used during upload
            # We use ticker_date_accession format
            # Need to extract accession from file_path or query
            file_path = row["file_path"]

            # Get accession number for this filing
            safe_path = str(file_path).replace("'", "''")
            filing_query = f"SELECT accession_number FROM metadata WHERE file_path = '{safe_path}'"
            filing_data = metadata_manager.query_metadata(METADATA_DB_PATH, filing_query)

            if len(filing_data) > 0:
                accession = filing_data.row(0, named=True)['accession_number']
                accession_short = accession.replace('-', '')[-8:] if accession else "unknown"
                filename_prefix = f"{ticker}_{filing_date}_{accession_short}"

                delete_result = morphik_client.delete_documents_by_prefix(
                    folder,
                    filename_prefix,
                    dry_run=dry_run
                )

                documents_deleted += delete_result['documents_deleted']
                print(f"    Deleted {delete_result['documents_deleted']} chunks")

        # Update metadata to mark filings as deleted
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
            'filings_found': len(df_filings),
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
