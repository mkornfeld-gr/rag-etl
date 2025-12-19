"""
Shared document chunking and enrichment utilities

Provides functions for:
- Chunking documents using Docling with structural awareness
- Enriching chunks with semantic context using Claude (with prompt caching)
- Preparing chunks for vector database upload

NOTE: Process ONE DOCUMENT AT A TIME through the full pipeline.
Within each document, enrichment is parallelized across chunks using async.
"""
from docling.chunking import HybridChunker
from transformers import AutoTokenizer
from docling_core.transforms.chunker.tokenizer.huggingface import HuggingFaceTokenizer
from docling.document_converter import DocumentConverter
import asyncio
from anthropic import AsyncAnthropic
from pathlib import Path
from typing import List, Dict, Any, Optional


async def get_semantic_context_with_caching(
    client: AsyncAnthropic,
    full_document: str,
    chunk_text: str,
    chunk_index: int,
    total_chunks: int,
    is_first_chunk: bool = False
) -> str:
    """
    Get semantic context from Claude with prompt caching

    Args:
        client: AsyncAnthropic client
        full_document: Full document text (will be cached)
        chunk_text: The specific chunk to contextualize
        chunk_index: Zero-indexed position of this chunk (0 to total_chunks-1)
        total_chunks: Total number of chunks in the document
        is_first_chunk: Whether this is the first chunk (for logging)

    Returns:
        Semantic context string
    """
    # Build chunk position instructions
    position_note = f"This is chunk {chunk_index + 1} of {total_chunks}."

    # Add table continuation guidance based on position
    if chunk_index == 0 and total_chunks > 1:
        # First chunk - only check for continuation forward
        table_note = "If this chunk ends with an incomplete table (cut-off rows), note that the table continues in the next chunk (chunk 2)."
    elif chunk_index == total_chunks - 1:
        # Last chunk - only check for continuation from previous
        table_note = f"If this chunk starts with an incomplete table (missing headers or partial rows), note that the table started in the previous chunk (chunk {chunk_index})."
    else:
        # Middle chunk - check both directions
        table_note = f"""If this chunk starts with an incomplete table (missing headers or partial rows), note that it continues from the previous chunk (chunk {chunk_index}).
If this chunk ends with an incomplete table (cut-off rows), note that it continues in the next chunk (chunk {chunk_index + 2})."""

    message = await client.messages.create(
        model="claude-haiku-4-5-20251001",
        max_tokens=150,
        system=[{
            "type": "text",
            "text": f"""You are a helpful assistant that provides context for document chunks.

<document>
{full_document}
</document>""",
            "cache_control": {"type": "ephemeral"}
        }],
        messages=[{
            "role": "user",
            "content": f"""Here is the chunk we want to situate within the whole document:
<chunk>
{chunk_text}
</chunk>

{position_note}

Please give a short succinct context to situate this chunk within the overall document for the purposes of improving search retrieval of the chunk.

If the chunk contains any URLs or links, note that these are external reference data.

{table_note}

Answer only with the succinct context and nothing else."""
        }]
    )
    return message.content[0].text


async def prepare_document_async(
    doc_path: str,
    client: AsyncAnthropic,
    doc_metadata: Dict[str, Any],
    max_concurrent: int = 30,
    tokenizer_model: str = "sentence-transformers/all-MiniLM-L6-v2",
    max_tokens: int = 512
) -> List[Dict[str, Any]]:
    """
    Async function to prepare a single document with semantic enrichment

    Args:
        doc_path: Path to the document to process
        client: AsyncAnthropic client for contextual enrichment
        doc_metadata: Document-level metadata to attach to chunks
        max_concurrent: Maximum concurrent API calls for semantic enrichment
        tokenizer_model: HuggingFace tokenizer model
        max_tokens: Maximum tokens per chunk

    Returns:
        List of enriched chunks ready for upload to Morphik
    """
    # Initialize chunker
    tokenizer = HuggingFaceTokenizer(
        tokenizer=AutoTokenizer.from_pretrained(tokenizer_model),
        max_tokens=max_tokens
    )
    chunker = HybridChunker(tokenizer=tokenizer, merge_peers=True)

    # Use docling to chunk with structural awareness
    doc = DocumentConverter().convert(source=doc_path).document
    chunks = list(chunker.chunk(dl_doc=doc))
    full_document = doc.export_to_markdown()

    # Process first chunk alone to cache the document
    total_chunks = len(chunks)
    print("Enriching first chunk (caching document)...")
    first_semantic_context = await get_semantic_context_with_caching(
        client, full_document, chunks[0].text,
        chunk_index=0, total_chunks=total_chunks, is_first_chunk=True
    )
    semantic_contexts = [first_semantic_context]

    # Process remaining chunks with controlled concurrency
    if len(chunks) > 1:
        semaphore = asyncio.Semaphore(max_concurrent)

        async def process_with_semaphore(chunk, idx):
            async with semaphore:
                return await get_semantic_context_with_caching(
                    client, full_document, chunk.text,
                    chunk_index=idx, total_chunks=total_chunks, is_first_chunk=False
                )

        print(f"  Enriching remaining {len(chunks)-1} chunks (max {max_concurrent} concurrent)...")
        remaining_contexts = await asyncio.gather(*[
            process_with_semaphore(chunk, i+1)
            for i, chunk in enumerate(chunks[1:])
        ])
        semantic_contexts.extend(remaining_contexts)

    # Build enriched chunks
    enriched_chunks = []
    for i, (chunk, semantic_context) in enumerate(zip(chunks, semantic_contexts)):
        # Get Docling's structural context
        docling_context = chunker.contextualize(chunk=chunk)

        # Build comprehensive chunk object
        enriched_chunk = {
            "text_to_embed": f"{semantic_context}\n\n{docling_context}",
            "original_text": chunk.text,
            "metadata": {
                **doc_metadata,
                "chunk_index": i,
                "semantic_context": semantic_context,
                "docling_context": docling_context,
            }
        }

        enriched_chunks.append(enriched_chunk)

    print(f"  ✓ Created {len(enriched_chunks)} enriched chunks")
    return enriched_chunks


def prepare_single_document(
    doc_path: str,
    anthropic_api_key: str,
    doc_metadata: Optional[Dict[str, Any]] = None,
    max_concurrent: int = 30,
    max_tokens: int = 512
) -> List[Dict[str, Any]]:
    """
    Prepare a single document for upload to Morphik

    This function chunks the document, enriches it with semantic context,
    and returns chunks ready for upload. Morphik will handle embedding generation.

    IMPORTANT: Call this function ONCE PER DOCUMENT. Do not parallelize across documents.
    Within the document, enrichment is parallelized across chunks automatically using async.

    Args:
        doc_path: Path to the document to process
        anthropic_api_key: Anthropic API key for contextual enrichment
        doc_metadata: Optional document-level metadata to attach to all chunks
        max_concurrent: Maximum concurrent API calls for semantic enrichment (default: 30)
        max_tokens: Maximum tokens per chunk (default: 512)
    Returns:
        List of enriched chunks ready for upload to Morphik
    """
    # Default metadata if not provided
    if doc_metadata is None:
        doc_metadata = {
            "source_file": doc_path,
            "document_name": Path(doc_path).stem,
        }
    # Run async pipeline
    async def _run():
        async with AsyncAnthropic(api_key=anthropic_api_key) as client:
            return await prepare_document_async(
                doc_path, client, doc_metadata, max_concurrent, max_tokens=max_tokens
            )
    return asyncio.run(_run())
