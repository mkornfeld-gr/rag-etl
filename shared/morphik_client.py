"""
Shared Morphik client utilities

Provides functions for:
- Uploading chunks to Morphik in parallel (using ThreadPoolExecutor)
- Managing folders and documents
- Handling retries and errors

NOTE: Chunks are uploaded in parallel using ThreadPoolExecutor.
"""
import time
from typing import List, Dict, Any, Optional
from concurrent.futures import ThreadPoolExecutor, as_completed
from morphik import Morphik


def upload_single_chunk(
    folder,
    chunk: Dict[str, Any],
    filename: str,
    chunk_index: int,
    use_colpali: bool = False
) -> Dict[str, Any]:
    """
    Upload a single chunk to Morphik folder

    Designed to be called in parallel by ThreadPoolExecutor.

    Args:
        folder: Morphik folder object
        chunk: Enriched chunk dictionary with 'text_to_embed' and 'metadata'
        filename: Filename to use in Morphik
        chunk_index: Index of this chunk (for error reporting)
        use_colpali: Whether to use ColPali embeddings (default: False, uses OpenAI)

    Returns:
        Dictionary with success status and any error
    """
    try:
        doc = folder.ingest_text(
            content=chunk['text_to_embed'],
            filename=filename,
            metadata=chunk['metadata'],
            use_colpali=use_colpali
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


def upload_chunks_parallel(
    folder,
    chunks: List[Dict[str, Any]],
    filename_prefix: str,
    max_workers: int = 5,
    delay_between_chunks: float = 0.1,
    use_colpali: bool = False
) -> Dict[str, Any]:
    """
    Upload multiple chunks to Morphik folder in parallel

    Uses ThreadPoolExecutor to upload chunks concurrently within a document.

    Args:
        folder: Morphik folder object
        chunks: List of enriched chunks with 'text_to_embed' and 'metadata'
        filename_prefix: Prefix for filenames (e.g., "AAPL_2025-01-15")
        max_workers: Maximum concurrent uploads (default: 5)
        delay_between_chunks: Delay in seconds between chunk uploads (default: 0.1s)
        use_colpali: Whether to use ColPali embeddings (default: False)

    Returns:
        Dictionary with upload results:
            - success: bool
            - total_chunks: int
            - chunks_uploaded: int
            - errors: List[str] or None
    """
    chunks_uploaded = 0
    errors = []

    # Use ThreadPoolExecutor to upload chunks in parallel
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        # Submit all chunks for upload
        future_to_chunk = {}
        for i, chunk in enumerate(chunks):
            # Use _filename from chunk if present, otherwise generate from prefix
            if '_filename' in chunk:
                filename = chunk['_filename']
            else:
                filename = f"{filename_prefix}_{chunk['metadata']['chunk_index']}.txt"

            future_to_chunk[executor.submit(
                upload_single_chunk,
                folder,
                chunk,
                filename,
                i,
                use_colpali
            )] = i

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

        # Optional delay between batches
        if delay_between_chunks > 0:
            time.sleep(delay_between_chunks)

    success = chunks_uploaded == len(chunks)

    return {
        'success': success,
        'total_chunks': len(chunks),
        'chunks_uploaded': chunks_uploaded,
        'errors': errors if errors else None
    }


def delete_documents_by_prefix(
    folder,
    filename_prefix: str,
    dry_run: bool = False,
    max_chunks: int = 1000
) -> Dict[str, Any]:
    """
    Delete all documents with a given filename prefix from Morphik folder

    Useful for re-uploading documents that failed or need to be refreshed.

    Args:
        folder: Morphik folder object
        filename_prefix: Prefix of filenames to delete (e.g., "AAPL_2025-01-15")
        dry_run: If True, only shows what would be deleted without deleting
        max_chunks: Maximum number of chunks to attempt deleting (default: 1000)

    Returns:
        Dictionary with deletion results:
            - success: bool
            - documents_deleted: int
            - errors: List[str] or None
    """
    documents_deleted = 0
    errors = []

    chunk_index = 0
    while chunk_index < max_chunks:
        filename = f"{filename_prefix}_chunk_{chunk_index}"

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
                # If we get an error, assume we've reached the end
                error_str = str(e).lower()
                if 'not found' in error_str or 'does not exist' in error_str:
                    break
                else:
                    # Some other error
                    errors.append(f"{filename}: {str(e)}")
                    break

    return {
        'success': len(errors) == 0,
        'documents_deleted': documents_deleted,
        'errors': errors if errors else None
    }


def get_or_create_folder(morphik_client: Morphik, folder_name: str):
    """
    Get or create a Morphik folder

    Args:
        morphik_client: Morphik client instance
        folder_name: Name of the folder

    Returns:
        Morphik folder object
    """
    return morphik_client.create_folder(name=folder_name)
