"""
Upload earnings transcripts and chunks to Morphik database
Processes one transcript at a time to avoid rate limiting
Updates metadata.ddb with upload status and errors
"""
import os
import sys
import time
from pathlib import Path
from typing import List, Dict, Any, Optional
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
import pytz
import duckdb
import polars as pl
from dotenv import load_dotenv
from morphik import Morphik

# Add parent directory to path to import from data_transformation
sys.path.append(str(Path(__file__).parent.parent))
from data_transformation.chunk import prepare_single_document

load_dotenv()

# Configuration
TIMEZONE = 'US/Eastern'
project_root = os.getenv('PROJECT_ROOT')
project_dir = f'{project_root}/data_ingestion/earnings_transcripts'
anthropic_api_key = os.getenv('ANTHROPIC_API_KEY')
# For local Morphik instance, leave URI empty or use None - Morphik will default to localhost:8000
morphik_uri = os.getenv('MORPHIK_URI', None)

# Folder organization for document types
EARNINGS_TRANSCRIPTS_FOLDER = "earnings_transcripts"


########################################################################
## Helper Functions
########################################################################

def _get_current_timestamp() -> datetime:
    """Returns current timestamp in configured timezone"""
    return datetime.now(pytz.timezone(TIMEZONE))


def _query_metadata_ddb(query: str = 'SELECT * FROM metadata') -> pl.DataFrame:
    """Query the metadata DuckDB database"""
    con = duckdb.connect(f"{project_dir}/metadata.ddb")
    df = con.execute(query).pl()
    con.close()
    return df


def _update_single_transcript_metadata(
    transcript_path: str,
    upload_timestamp: Optional[datetime] = None,
    error: Optional[str] = None
) -> None:
    """
    Update metadata.ddb for a single transcript after upload attempt
    Args:
        transcript_path: Path to the transcript file
        upload_timestamp: Timestamp of successful upload (None if failed)
        error: Error message if upload failed
    """
    # Escape single quotes in paths and error messages for SQL
    safe_path = transcript_path.replace("'", "''")
    current_time = _get_current_timestamp().isoformat()
    con = duckdb.connect(f'{project_dir}/metadata.ddb')
    if upload_timestamp:
        # Success: set upload_timestamp, clear errors, update last_updated
        con.execute(f"""
            UPDATE metadata
            SET upload_timestamp = '{upload_timestamp.isoformat()}',
                last_updated = '{current_time}',
                errors = NULL
            WHERE transcript_path = '{safe_path}'
        """)
        print(f"Updated metadata.ddb: upload_timestamp = {upload_timestamp.isoformat()}")
    else:
        # Failure: set error message, update last_updated
        safe_error = error.replace("'", "''") if error else 'Unknown error'
        con.execute(f"""
            UPDATE metadata
            SET last_updated = '{current_time}',
                errors = '{safe_error}'
            WHERE transcript_path = '{safe_path}'
        """)
        print(f"Updated metadata.ddb: errors = {error}")
    con.close()


def _extract_metadata_from_record(record: Dict[str, Any]) -> Dict[str, Any]:
    """
    Extract metadata for Morphik from a metadata database record
    Args:
        record: Row from metadata database
    Returns:
        Dictionary with metadata fields for Morphik
    """
    return {
        "document_type": "earnings_transcript",
        "ticker": record['ticker'],
        "company_name": record['name'],
        "sector": record['sector'],
        "transcript_date": record['transcript_date'].isoformat() if record['transcript_date'] else None,
        "transcript_year": record['transcript_year'],
        "transcript_quarter": record['transcript_quarter'],
        "fiscal_year": record['fiscal_year'],
        "fiscal_quarter": record['fiscal_quarter'],
    }


########################################################################
## Delete Functions
########################################################################

def delete_ticker_documents(
    ticker: str,
    morphik_client: Morphik,
    dry_run: bool = False
) -> Dict[str, Any]:
    """
    Delete all documents/chunks for a given ticker from Morphik and update metadata.ddb
    This is useful for re-uploading transcripts that failed or need to be refreshed.
    Args:
        ticker: Stock ticker symbol to delete documents for
        morphik_client: Morphik client instance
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
        # Get all transcripts for this ticker from metadata.ddb
        safe_ticker = ticker.replace("'", "''")
        query = f"""
            SELECT ticker, transcript_date, transcript_path, upload_timestamp
            FROM metadata
            WHERE ticker = '{safe_ticker}'
            AND upload_timestamp IS NOT NULL
        """
        df_transcripts = _query_metadata_ddb(query)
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
        folder = morphik_client.create_folder(name=EARNINGS_TRANSCRIPTS_FOLDER)
        documents_deleted = 0
        errors = []
        # For each transcript, delete all its chunks
        for row in df_transcripts.iter_rows(named=True):
            transcript_date = row["transcript_date"].isoformat() if row["transcript_date"] else "unknown"
            transcript_path = row["transcript_path"]
            print(f"  Processing {ticker} transcript from {transcript_date}...")
            # We need to figure out how many chunks this transcript has
            # Since we don't store chunk count in metadata, we'll try to delete chunks
            # until we get an error (chunk doesn't exist)
            chunk_index = 0
            while True:
                filename = f"{ticker}_{transcript_date}_chunk_{chunk_index}"
                if dry_run:
                    print(f"    [DRY RUN] Would delete: {filename}")
                    documents_deleted += 1
                    chunk_index += 1
                    # For dry run, stop after showing 3 chunks
                    if chunk_index >= 3:
                        print(f"    [DRY RUN] ... (continuing for remaining chunks)")
                        break
                else:
                    try:
                        folder.delete_document_by_filename(filename)
                        documents_deleted += 1
                        chunk_index += 1
                    except Exception as e:
                        # If we get an error, assume we've reached the end of chunks for this transcript
                        error_str = str(e).lower()
                        if 'not found' in error_str or 'does not exist' in error_str:
                            break
                        else:
                            # Some other error
                            errors.append(f"{filename}: {str(e)}")
                            break
            print(f"Deleted {chunk_index} chunks for {transcript_date}")
        # Update metadata.ddb to mark transcripts as deleted
        if not dry_run:
            print(f"\nUpdating metadata.ddb...")
            con = duckdb.connect(f'{project_dir}/metadata.ddb')
            con.execute(f"""
                UPDATE metadata
                SET deleted_timestamp = '{_get_current_timestamp().isoformat()}',
                    upload_timestamp = NULL,
                    last_updated = '{_get_current_timestamp().isoformat()}'
                WHERE ticker = '{safe_ticker}'
                AND upload_timestamp IS NOT NULL
            """)
            con.close()
            print(f"Updated metadata.ddb: set deleted_timestamp, cleared upload_timestamp")
        result = {
            'success': len(errors) == 0,
            'ticker': ticker,
            'transcripts_found': len(df_transcripts),
            'documents_deleted': documents_deleted,
            'errors': errors if errors else None
        }
        if result['success']:
            print(f"\nSuccessfully deleted {documents_deleted} documents for {ticker}")
        else:
            print(f"WARNING: Deleted {documents_deleted} documents with {len(errors)} errors")
        return result
    except Exception as e:
        error_msg = str(e)
        print(f"ERROR: Failed to delete documents for {ticker}: {error_msg}")
        return {
            'success': False,
            'ticker': ticker,
            'error': error_msg
        }


def delete_and_reupload_failed_transcripts(
    morphik_client: Morphik,
    max_concurrent: int = 20,
    max_concurrent_uploads: int = 5,
    delay_between_chunks: float = 0.1,
    delay_between_transcripts: float = 2.0
) -> None:
    """
    Find all transcripts with errors, delete them from Morphik, and re-upload
    Args:
        morphik_client: Morphik client instance
        max_concurrent: Max concurrent API calls for semantic enrichment
        max_concurrent_uploads: Max concurrent chunk uploads
        delay_between_chunks: Delay between chunk uploads
        delay_between_transcripts: Delay between transcripts
    """
    print(f"\n{'='*60}")
    print("Finding and re-uploading failed transcripts")
    print(f"{'='*60}\n")
    # Find all transcripts with errors
    query = """
        SELECT DISTINCT ticker, transcript_path
        FROM metadata
        WHERE errors IS NOT NULL
        AND download_timestamp IS NOT NULL
        ORDER BY ticker
    """
    df_failed = _query_metadata_ddb(query)
    if len(df_failed) == 0:
        print("No failed transcripts found.")
        return
    print(f"Found {len(df_failed)} failed transcripts")
    # Group by ticker to delete efficiently
    tickers_with_errors = df_failed['ticker'].unique().to_list()
    print(f"Affecting {len(tickers_with_errors)} tickers")
    # Delete documents for each ticker
    for ticker in tickers_with_errors:
        delete_result = delete_ticker_documents(ticker, morphik_client, dry_run=False)
        if not delete_result['success']:
            print(f"WARNING: Skipping re-upload for {ticker} due to deletion errors")
            continue
        time.sleep(1)  # Brief pause between delete and upload
    # Now re-upload the failed transcripts
    print(f"\n{'='*60}")
    print("Re-uploading transcripts...")
    print(f"{'='*60}\n")
    results = []
    for idx, path in enumerate(df_failed['transcript_path'].to_list(), 1):
        print(f"\nTranscript {idx}/{len(df_failed)}")
        result = upload_single_transcript(
            path,
            morphik_client,
            max_concurrent=max_concurrent,
            max_concurrent_uploads=max_concurrent_uploads,
            delay_between_chunks=delay_between_chunks
        )
        results.append(result)
        if idx < len(df_failed) and delay_between_transcripts > 0:
            print(f"Waiting {delay_between_transcripts}s before next transcript...")
            time.sleep(delay_between_transcripts)
    # Print summary
    df_results = pl.DataFrame(results)
    successful = df_results.filter(pl.col('success')).shape[0]
    failed = len(results) - successful
    print(f"\n{'='*60}")
    print(f"Re-upload Summary:")
    print(f"  Successful: {successful}")
    print(f"  Failed: {failed}")
    print(f"{'='*60}")


########################################################################
## Main Upload Functions
########################################################################

def _upload_single_chunk(folder, chunk: Dict[str, Any], doc_metadata: Dict[str, Any], ticker: str, chunk_index: int) -> Dict[str, Any]:
    """
    Helper function to upload a single chunk to Morphik folder
    Designed to be called in parallel by ThreadPoolExecutor
    Args:
        folder: Morphik folder object
        chunk: Enriched chunk dictionary
        doc_metadata: Document-level metadata
        ticker: Stock ticker
        chunk_index: Index of this chunk
    Returns:
        Dictionary with success status and any error
    """
    try:
        # Combine document metadata with chunk-specific metadata
        chunk_metadata = {
            **doc_metadata,
            "chunk_index": chunk['metadata']['chunk_index'],
            "semantic_context": chunk['metadata']['semantic_context'],
        }
        # Upload to Morphik folder with use_colpali=False (using OpenAI embeddings instead)
        doc = folder.ingest_text(
            content=chunk['text_to_embed'],
            filename=f"{ticker}_{doc_metadata['transcript_date']}_chunk_{chunk['metadata']['chunk_index']}",
            metadata=chunk_metadata,
            use_colpali=False
        )
        return {
            'success': True,
            'chunk_index': chunk_index,
            'error': None
        }
    except Exception as e:
        return {
            'success': False,
            'chunk_index': chunk_index,
            'error': str(e)
        }


def upload_single_transcript(
    transcript_path: str,
    morphik_client: Morphik,
    max_concurrent: int = 20,
    max_concurrent_uploads: int = 5,
    delay_between_chunks: float = 0.1
) -> Dict[str, Any]:
    """
    Process and upload a single earnings transcript to Morphik
    Processes one transcript completely before returning
    Updates metadata.ddb with results
    Args:
        transcript_path: Path to the transcript file
        morphik_client: Morphik client instance
        max_concurrent: Max concurrent API calls for semantic enrichment (default: 20)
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
        metadata_df = _query_metadata_ddb(
            f"SELECT * FROM metadata WHERE transcript_path = '{safe_path}'"
        )
        if len(metadata_df) == 0:
            error_msg = 'Transcript not found in metadata database'
            print(f"Error: {error_msg}")
            _update_single_transcript_metadata(transcript_path, error=error_msg)
            return {
                'success': False,
                'transcript_path': transcript_path,
                'error': error_msg
            }
        record = metadata_df.row(0, named=True)
        doc_metadata = _extract_metadata_from_record(record)
        ticker = doc_metadata['ticker']
        # Step 1: Chunk and enrich document
        print(f"Step 1: Chunking and enriching {ticker} transcript...")
        chunks = prepare_single_document(
            transcript_path,
            anthropic_api_key,
            max_concurrent=max_concurrent
        )
        print(f"Ready to upload {len(chunks)} chunks")
        # Step 2: Upload to Morphik with parallel chunk uploads
        print(f"Step 2: Uploading chunks to Morphik (max {max_concurrent_uploads} concurrent)...")
        # Create/get folder for earnings transcripts
        folder = morphik_client.create_folder(name=EARNINGS_TRANSCRIPTS_FOLDER)
        chunks_uploaded = 0
        errors = []
        # Use ThreadPoolExecutor to upload chunks in parallel
        with ThreadPoolExecutor(max_workers=max_concurrent_uploads) as executor:
            # Submit all chunks for upload
            future_to_chunk = {
                executor.submit(_upload_single_chunk, folder, chunk, doc_metadata, ticker, i): i
                for i, chunk in enumerate(chunks)
            }
            # Process results as they complete
            for future in as_completed(future_to_chunk):
                chunk_index = future_to_chunk[future]
                try:
                    result = future.result()
                    if result['success']:
                        chunks_uploaded += 1
                    else:
                        error_msg = f"Chunk {result['chunk_index']}: {result['error']}"
                        errors.append(error_msg)
                        print(f"  Error uploading chunk {result['chunk_index']}: {result['error']}")
                    # Progress indicator
                    if chunks_uploaded % 10 == 0 or chunks_uploaded == len(chunks):
                        print(f"  Uploaded {chunks_uploaded}/{len(chunks)} chunks")
                except Exception as e:
                    error_msg = f"Chunk {chunk_index}: {str(e)}"
                    errors.append(error_msg)
                    print(f"  Error processing chunk {chunk_index}: {str(e)}")
            # Optional: delay between batches if specified
            if delay_between_chunks > 0:
                time.sleep(delay_between_chunks)
        success = chunks_uploaded == len(chunks)
        if success:
            print(f"Successfully uploaded {ticker}: {chunks_uploaded}/{len(chunks)} chunks")
        else:
            print(f"Partially uploaded {ticker}: {chunks_uploaded}/{len(chunks)} chunks ({len(errors)} errors)")
        print("Step 3: Updating metadata.ddb...")
        if success:
            _update_single_transcript_metadata(transcript_path, upload_timestamp=_get_current_timestamp())
        else:
            _update_single_transcript_metadata(transcript_path, error=' | '.join(errors))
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
        _update_single_transcript_metadata(transcript_path, error=error_msg)
        return {
            'success': False,
            'transcript_path': transcript_path,
            'error': error_msg
        }


def upload_transcripts_sequential(
    tickers: Optional[List[str]] = None,
    limit: Optional[int] = None,
    skip_existing: bool = True,
    max_concurrent: int = 20,
    max_concurrent_uploads: int = 5,
    delay_between_chunks: float = 0.1,
    delay_between_transcripts: float = 2.0,
    morphik_uri_override: str = None,
    is_local: bool = True
) -> None:
    """
    Upload earnings transcripts to Morphik one at a time (sequential processing)
    Updates metadata.ddb after each transcript upload
    This function processes one transcript completely before moving to the next,
    which helps avoid rate limiting issues. Within each transcript, chunks are
    uploaded in parallel for better performance.
    Args:
        tickers: Optional list of tickers to upload. If None, uploads all pending.
        limit: Optional limit on number of transcripts to upload
        skip_existing: If True, skips transcripts already uploaded (default: True)
        max_concurrent: Max concurrent API calls for semantic enrichment (default: 20)
        max_concurrent_uploads: Max concurrent chunk uploads per transcript (default: 5)
        delay_between_chunks: Delay in seconds between chunk uploads (default: 0.1s)
        delay_between_transcripts: Delay in seconds between transcripts (default: 2.0s)
        morphik_uri_override: Morphik connection URI (defaults to env variable or None for local)
        is_local: If True, uses local Morphik instance (default: True)
    """
    # Initialize Morphik client
    uri = morphik_uri_override if morphik_uri_override is not None else morphik_uri
    # Build query for pending transcripts
    query = 'SELECT * FROM metadata WHERE download_timestamp IS NOT NULL'
    if skip_existing:
        query += ' AND upload_timestamp IS NULL'
    if tickers:
        ticker_list = "', '".join(tickers)
        query += f" AND ticker IN ('{ticker_list}')"
    if limit:
        query += f" LIMIT {limit}"
    df_pending = _query_metadata_ddb(query)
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
    # Initialize Morphik client with proper parameters
    # For local instance, use is_local=True and uri can be None (defaults to localhost:8000)
    morphik_kwargs = {'is_local': is_local}
    if uri is not None:
        morphik_kwargs['uri'] = uri
    with Morphik(**morphik_kwargs) as morphik_client:
        for idx, path in enumerate(df_pending['transcript_path'].to_list(), 1):
            print(f"\nTranscript {idx}/{len(df_pending)}")
            result = upload_single_transcript(
                path,
                morphik_client,
                max_concurrent=max_concurrent,
                max_concurrent_uploads=max_concurrent_uploads,
                delay_between_chunks=delay_between_chunks
            )
            results.append(result)
            # Delay between transcripts to avoid rate limiting
            if idx < len(df_pending) and delay_between_transcripts > 0:
                print(f"Waiting {delay_between_transcripts}s before next transcript...")
                time.sleep(delay_between_transcripts)
    # Print final summary
    df_results = pl.DataFrame(results)
    successful = df_results.filter(pl.col('success')).shape[0]
    failed = len(results) - successful
    total_chunks = df_results.filter(pl.col('success')).select(pl.col('chunks_uploaded').sum()).item()
    print(f"\n{'='*60}")
    print(f"Upload Summary:")
    print(f"  Transcripts processed: {len(results)}")
    print(f"  Successful: {successful}")
    print(f"  Failed: {failed}")
    print(f"  Total chunks uploaded: {total_chunks}")
    print(f"  metadata.ddb has been updated for all transcripts")
    print(f"{'='*60}")


########################################################################
## Example Usage
########################################################################

if __name__ == "__main__":
    # Example: Upload all pending transcripts sequentially

    # upload_transcripts_sequential(
    #     skip_existing=True,
    #     max_concurrent=30,  # Concurrent API calls for semantic enrichment
    #     max_concurrent_uploads=25,  # Parallel chunk uploads (5-10 recommended)
    #     delay_between_chunks=0.5,  # 100ms delay between chunk batches
    #     delay_between_transcripts=0.5  # 2 seconds between transcripts
    # )

    # Example: Upload specific tickers
    # upload_transcripts_sequential(
    #     tickers=['CMCSA'],
    #     skip_existing=True,
    #     max_concurrent=30,
    #     max_concurrent_uploads=30,  # Can increase for faster uploads
    #     delay_between_transcripts=1.0  # 3 seconds between transcripts
    # )

    # Example: Upload just 5 transcripts for testing
    # upload_transcripts_sequential(
    #     limit=5,
    #     skip_existing=True,
    #     max_concurrent_uploads=3  # Lower for testing
    # )

    # Example: Delete all documents for a specific ticker (with dry run first)
    # with Morphik(is_local=True) as morphik_client:
    #     # First do a dry run to see what would be deleted
    #     delete_ticker_documents('AAPL', morphik_client, dry_run=True)
    #
    #     # Then actually delete
    #     delete_ticker_documents('AAPL', morphik_client, dry_run=False)

    # Example: Delete and re-upload all failed transcripts
    with Morphik(is_local=True) as morphik_client:
        delete_and_reupload_failed_transcripts(
            morphik_client,
            max_concurrent=25,
            max_concurrent_uploads=25
        )
