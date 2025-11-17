"""
SEC 8-K Pipeline - Transformation

Handles:
- Chunking 8-K exhibits using Docling
- Enriching chunks with Claude semantic context
- Preparing chunks for upload to Morphik

Uses shared chunking utilities with 8-K-specific metadata.
Each 8-K filing has multiple exhibits (main.md, pr_*.md, item_*.md) that are
processed separately with their own metadata.
"""

import os
from pathlib import Path
from typing import List, Dict, Any

# Import shared utilities
import sys
sys.path.insert(0, str(Path(__file__).parent.parent.parent))
from shared import chunking


def prepare_8k_exhibit(
    exhibit_path: str,
    ticker: str,
    company_name: str,
    sector: str,
    filing_date: str,
    accession_number: str,
    eight_k_items: List[str],
    exhibit_type: str,
    exhibit_name: str,
    max_concurrent: int = 30,
    max_tokens: int = 1024
) -> List[Dict[str, Any]]:
    """
    Prepare a single 8-K exhibit for upload
    Chunks the exhibit, enriches with semantic context, and adds
    8-K-specific metadata.
    Args:
        exhibit_path: Path to the exhibit markdown file
        ticker: Stock ticker symbol
        company_name: Company name
        sector: Company sector
        filing_date: Date of filing (ISO format)
        accession_number: SEC accession number
        eight_k_items: List of 8-K items in this filing (e.g., ["Item 2.02", "Item 9.01"])
        exhibit_type: Type of exhibit ('main_form', 'press_release', 'item')
        exhibit_name: Name/description of exhibit
        max_concurrent: Max concurrent API calls for enrichment (default: 30)
        max_tokens: Maximum tokens per chunk (default: 1024 for better table handling)
    Returns:
        List of enriched chunks ready for upload to Morphik
    """
    # Get Anthropic API key
    anthropic_api_key = os.getenv('ANTHROPIC_API_KEY')
    if not anthropic_api_key:
        raise ValueError("ANTHROPIC_API_KEY environment variable is required")
    # Build 8-K-specific metadata
    doc_metadata = {
        "source_file": exhibit_path,
        "document_name": Path(exhibit_path).stem,
        "document_type": "sec_8k",
        "ticker": ticker,
        "company_name": company_name,
        "sector": sector,
        "filing_date": filing_date,
        "accession_number": accession_number,
        "exhibit_type": exhibit_type,  # 'main_form', 'press_release', or 'item'
        "exhibit_name": exhibit_name,  # Human-readable name
    }
    # Use shared chunking utility
    return chunking.prepare_single_document(
        exhibit_path,
        anthropic_api_key,
        doc_metadata=doc_metadata,
        max_concurrent=max_concurrent,
        max_tokens=max_tokens
    )


def prepare_8k_filing(
    filing_dir: str,
    ticker: str,
    company_name: str,
    sector: str,
    filing_date: str,
    accession_number: str,
    eight_k_items: List[str],
    max_concurrent: int = 30,
    max_tokens: int = 1024
) -> Dict[str, List[Dict[str, Any]]]:
    """
    Prepare all exhibits from a single 8-K filing directory
    Processes all markdown files in the directory (main.md, pr_*.md, item_*.md)
    and returns enriched chunks for each exhibit.
    Args:
        filing_dir: Path to filing directory (e.g., data/AAPL/2025/2025-10-30/)
        ticker: Stock ticker symbol
        company_name: Company name
        sector: Company sector
        filing_date: Date of filing (ISO format)
        accession_number: SEC accession number
        eight_k_items: List of 8-K items (e.g., ["Item 2.02", "Item 9.01"])
        max_concurrent: Max concurrent API calls for enrichment (default: 30)
        max_tokens: Maximum tokens per chunk (default: 1024 for better table handling)
    Returns:
        Dictionary mapping exhibit paths to their enriched chunks:
        {
            'main.md': [chunk1, chunk2, ...],
            'pr_1.md': [chunk1, chunk2, ...],
            'item_2.02.md': [chunk1, chunk2, ...]
        }
    """
    filing_dir_path = Path(filing_dir)
    if not filing_dir_path.exists():
        raise ValueError(f"Filing directory not found: {filing_dir}")
    # Find all markdown files
    md_files = sorted(filing_dir_path.glob("*.md"))
    if not md_files:
        raise ValueError(f"No markdown files found in {filing_dir}")
    results = {}
    for md_file in md_files:
        # Determine exhibit type and name
        filename = md_file.name
        if filename == "main.md":
            exhibit_type = "main_form"
            exhibit_name = "Main 8-K Form"
        elif filename.startswith("pr_"):
            exhibit_type = "press_release"
            exhibit_name = "Press Release"
        elif filename.startswith("item_"):
            exhibit_type = "item"
            # Extract item number from filename (e.g., "item_2.02.md" -> "Item 2.02")
            item_num = filename.replace("item_", "").replace(".md", "")
            exhibit_name = f"Item {item_num}"
        else:
            # Unknown type, skip or handle as other
            continue
        print(f"  Processing {filename}...")
        # Prepare this exhibit
        chunks = prepare_8k_exhibit(
            exhibit_path=str(md_file),
            ticker=ticker,
            company_name=company_name,
            sector=sector,
            filing_date=filing_date,
            accession_number=accession_number,
            eight_k_items=eight_k_items,
            exhibit_type=exhibit_type,
            exhibit_name=exhibit_name,
            max_concurrent=max_concurrent,
            max_tokens=max_tokens
        )
        results[filename] = chunks
    return results


########################################################################
## Example Usage (uncomment to run in REPL)
########################################################################
#
# # Test with a single filing (AAPL 2025-10-30)
# import json
# from pipelines.sec_8k import ingestion
#
# ticker = "MSFT"
# filing_date_str = "2025-10-29"
#
# # Get metadata from database
# df = ingestion.query_metadata(f"""
#     SELECT * FROM metadata
#     WHERE ticker = '{ticker}' AND filing_date = '{filing_date_str}'
# """)
# record = df.row(0, named=True)
#
# # Get filing directory
# filing_dir = Path(record['file_path']).parent
# eight_k_items = json.loads(record['eight_k_items']) if record['eight_k_items'] else []
#
# # Run transformation
# results = prepare_8k_filing(
#     filing_dir=str(filing_dir),
#     ticker=ticker,
#     company_name=record['name'],
#     sector=record['sector'],
#     filing_date=record['filing_date'].isoformat(),
#     accession_number=record['accession_number'],
#     eight_k_items=eight_k_items,
#     max_concurrent=30,
#     max_tokens=512  # Larger chunks for better table handling (can adjust: 512, 1024, 2048)
# )
#
# # Show results
# print(f"Exhibits processed: {len(results)}")
# print(f"Total chunks: {sum(len(chunks) for chunks in results.values())}")
# for filename, chunks in results.items():
#     print(f"{filename}: {len(chunks)} chunks")
#
# # Show sample chunk
# sample_chunk = results['pr_1.md'][5]
# print(f"\nSample chunk metadata: {sample_chunk['metadata']['ticker']}, {sample_chunk['metadata']['exhibit_type']}")
# print(f"Semantic context: {sample_chunk['metadata']['semantic_context']}")
# print(f"Original text: {sample_chunk['original_text']}...")
