from docling_core.types.doc import DoclingDocument
from docling.chunking import HybridChunker
from docling.datamodel.base_models import InputFormat
from docling.datamodel.pipeline_options import PdfPipelineOptions
from transformers import AutoTokenizer
from docling_core.transforms.chunker.tokenizer.huggingface import HuggingFaceTokenizer
from docling.document_converter import DocumentConverter
import os
from dotenv import load_dotenv
import anthropic
import duckdb
import polars as pl
import asyncio
# from openai import AsyncOpenAI  # NOTE: Removed - Morphik handles embeddings now
from anthropic import AsyncAnthropic
from pathlib import Path

load_dotenv()

fmp_api_key = os.getenv('FMP_API_KEY')
project_root = os.getenv('PROJECT_ROOT')
project_dir = f'{project_root}/data_ingestion/earnings_transcripts'
anthropic_api_key = os.getenv('ANTHROPIC_API_KEY')
# openai_api_key = os.getenv('OPENAI_API_KEY')  # NOTE: Not needed - Morphik handles embeddings now
#
# con = duckdb.connect(f"{project_dir}/metadata.ddb")
# df = con.execute('SELECT * FROM metadata').pl()
# con.close()

async def get_semantic_context_with_caching(client, full_document, chunk_text, is_first_chunk=False):
    """
    Async function to get semantic context from Claude with prompt caching.
    """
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

Please give a short succinct context to situate this chunk within the overall document for the purposes of improving search retrieval of the chunk. Answer only with the succinct context and nothing else."""
        }]
    )
    return message.content[0].text

# NOTE: Embedding generation now handled by Morphik with OpenAI text-embedding-3-small
# Keeping this function commented out for reference
# async def get_embedding_single(text, openai_client, model="text-embedding-3-small"):
#     """
#     Async function to get embedding for a single text using OpenAI.
#
#     Args:
#         text: Text string to embed
#         openai_client: AsyncOpenAI client instance
#         model: OpenAI embedding model to use (default: text-embedding-3-small)
#
#     Returns:
#         Embedding vector (list of floats) or None if error
#     """
#     try:
#         response = await openai_client.embeddings.create(
#             model=model,
#             input=[text],
#             encoding_format="float"
#         )
#         return response.data[0].embedding
#     except Exception as e:
#         print(f"Error generating embedding: {e}")
#         return None

async def _prepare_single_document_async(doc_path, client, max_concurrent=30):
    """
    Async function to prepare a single document with semantic enrichment.
    Prepares chunks with semantic context for upload to Morphik.

    NOTE: Embedding generation removed - Morphik handles embeddings with OpenAI text-embedding-3-small

    Args:
        doc_path: Path to the document to process
        client: AsyncAnthropic client for contextual enrichment
        max_concurrent: Maximum number of concurrent API calls for semantic enrichment

    Returns:
        List of enriched chunks ready for upload to Morphik
    """
    # Step 1: Use docling to chunk with structural awareness
    doc = DocumentConverter().convert(source=doc_path).document
    tokenizer = HuggingFaceTokenizer(
        tokenizer=AutoTokenizer.from_pretrained("sentence-transformers/all-MiniLM-L6-v2"),
        max_tokens=512
    )
    chunker = HybridChunker(tokenizer=tokenizer, merge_peers=True)
    chunks = list(chunker.chunk(dl_doc=doc))

    full_document = doc.export_to_markdown()

    # Extract document-level metadata
    doc_metadata = {
        "source_file": doc_path,
        "document_name": doc.name if hasattr(doc, 'name') else Path(doc_path).stem,
        "origin_mimetype": doc.origin.mimetype if hasattr(doc, 'origin') else None,
    }

    # Process first chunk alone to cache the document
    print(f"  Enriching first chunk (caching document)...")
    first_semantic_context = await get_semantic_context_with_caching(
        client, full_document, chunks[0].text, is_first_chunk=True
    )
    semantic_contexts = [first_semantic_context]

    # Now process remaining chunks with controlled concurrency
    if len(chunks) > 1:
        semaphore = asyncio.Semaphore(max_concurrent)

        async def process_with_semaphore(chunk):
            async with semaphore:
                return await get_semantic_context_with_caching(
                    client, full_document, chunk.text, is_first_chunk=False
                )

        print(f"  Enriching remaining {len(chunks)-1} chunks (max {max_concurrent} concurrent)...")
        remaining_contexts = await asyncio.gather(*[
            process_with_semaphore(chunk)
            for chunk in chunks[1:]
        ])
        semantic_contexts.extend(remaining_contexts)

    # Build enriched chunks
    enriched_chunks = []
    for i, (chunk, semantic_context) in enumerate(zip(chunks, semantic_contexts)):
        # Get Docling's structural context
        docling_context = chunker.contextualize(chunk=chunk)

        # Serialize doc_items properly
        doc_items_serialized = []
        if hasattr(chunk.meta, 'doc_items'):
            for item in chunk.meta.doc_items:
                try:
                    doc_items_serialized.append(
                        item.model_dump() if hasattr(item, 'model_dump') else item.dict()
                    )
                except:
                    doc_items_serialized.append({
                        "label": str(item.label) if hasattr(item, 'label') else str(item)
                    })

        # Serialize origin properly
        origin_serialized = None
        if hasattr(chunk.meta, 'origin') and chunk.meta.origin:
            try:
                origin_serialized = (
                    chunk.meta.origin.model_dump()
                    if hasattr(chunk.meta.origin, 'model_dump')
                    else chunk.meta.origin.dict()
                )
            except:
                origin_serialized = str(chunk.meta.origin)

        # Build comprehensive chunk object
        enriched_chunk = {
            "text_to_embed": f"{semantic_context}\n\n{docling_context}",
            "original_text": chunk.text,
            "metadata": {
                **doc_metadata,
                "chunk_index": i,
                "semantic_context": semantic_context,
                "docling_context": docling_context,
                "headings": chunk.meta.headings if hasattr(chunk.meta, 'headings') else [],
                "captions": chunk.meta.captions if hasattr(chunk.meta, 'captions') else [],
                "doc_items": doc_items_serialized,
                "origin": origin_serialized,
            }
        }

        enriched_chunks.append(enriched_chunk)

    print(f"  ✓ Created {len(enriched_chunks)} enriched chunks")
    return enriched_chunks


def prepare_single_document(doc_path: str, anthropic_api_key: str, max_concurrent: int = 30):
    """
    Prepare a single document for upload to Morphik.

    This function chunks the document, enriches it with semantic context,
    and returns chunks ready for upload. Morphik will handle embedding generation.

    Args:
        doc_path: Path to the document to process
        anthropic_api_key: Anthropic API key for contextual enrichment
        max_concurrent: Maximum number of concurrent API calls for semantic enrichment (default: 30)

    Returns:
        List of enriched chunks ready for upload to Morphik
    """
    async def _run():
        async with AsyncAnthropic(api_key=anthropic_api_key) as client:
            return await _prepare_single_document_async(doc_path, client, max_concurrent)

    return asyncio.run(_run())


# Usage example
# chunks = prepare_single_document(
#     "/path/to/transcript.md",
#     anthropic_api_key,
#     max_concurrent=30
# )
