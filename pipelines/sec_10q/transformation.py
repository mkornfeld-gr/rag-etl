"""
SEC 10-Q Pipeline - Transformation

Handles:
- Chunking 10-Q exhibits using Docling
- Enriching chunks with Claude semantic context
- Preparing chunks for upload to Morphik

KEY DIFFERENCE FROM 8-K: Exhibit-level parallelization
- 8-K: Processes exhibits sequentially (one at a time)
- 10-Q: Processes ALL exhibits of one filing in parallel

Uses shared chunking utilities with 10-Q-specific metadata.
Each 10-Q filing has multiple exhibits (main.md, ex_31.1.md, ex_32.1.md, etc.)
that are processed in parallel with their own metadata.
"""

import os
import re
from pathlib import Path
from typing import List, Dict, Any
from concurrent.futures import ThreadPoolExecutor, as_completed

# Import shared utilities
import sys
sys.path.insert(0, str(Path(__file__).parent.parent.parent))
from shared import chunking


def clean_markdown_tables(markdown_text: str) -> str:
    """
    Clean up malformed markdown tables from EdgarTools

    EdgarTools often generates tables with multi-line headers and excessive whitespace:
    - Headers split across multiple lines
    - Inconsistent spacing within cells
    - Extra blank lines in tables

    This function normalizes the tables for better Docling parsing.

    Args:
        markdown_text: Raw markdown text from EdgarTools

    Returns:
        Cleaned markdown text
    """
    lines = markdown_text.split('\n')
    cleaned_lines = []
    in_table = False

    for i, line in enumerate(lines):
        # Detect table rows (lines with pipe characters)
        is_table_line = '|' in line and line.strip().startswith('|')

        if is_table_line:
            in_table = True

            # Collapse multi-line cells by checking if next line continues the cell
            # (no proper table separator and contains continuation text)
            if i + 1 < len(lines):
                next_line = lines[i + 1].strip()
                # If next line looks like a continuation (doesn't start with |, has content)
                if next_line and not next_line.startswith('|') and not next_line.startswith(':--'):
                    # This is a multi-line cell - merge with current line
                    line = line.rstrip() + ' ' + next_line.strip()
                    lines[i + 1] = ''  # Clear the next line so we don't process it again

            # Normalize cell spacing (collapse multiple spaces)
            line = re.sub(r'\s{2,}', ' ', line)

            cleaned_lines.append(line)
        else:
            # Not a table line
            if in_table and not line.strip():
                # Skip blank lines immediately after tables
                in_table = False
            elif line.strip():  # Skip empty continuation lines
                cleaned_lines.append(line)
                in_table = False

    return '\n'.join(cleaned_lines)


def prepare_10q_exhibit(
    exhibit_path: str,
    ticker: str,
    company_name: str,
    sector: str,
    filing_date: str,
    calendar_year: int,
    calendar_quarter: int,
    period_end_date: str,
    accession_number: str,
    exhibit_type: str,
    exhibit_name: str,
    max_concurrent: int = 30,
    max_tokens: int = 1024
) -> List[Dict[str, Any]]:
    """
    Prepare a single 10-Q exhibit for upload

    Chunks the exhibit, enriches with semantic context, and adds
    10-Q-specific metadata.

    Args:
        exhibit_path: Path to the exhibit markdown file
        ticker: Stock ticker symbol
        company_name: Company name
        sector: Company sector
        filing_date: Date of filing (ISO format)
        calendar_year: Calendar year (e.g., 2025)
        calendar_quarter: Calendar quarter (1-4)
        period_end_date: Last day of the quarter covered by this 10-Q (ISO format)
        accession_number: SEC accession number
        exhibit_type: Type of exhibit ('main_form', 'certification_302', 'certification_906', 'exhibit')
        exhibit_name: Name/description of exhibit
        max_concurrent: Max concurrent API calls for enrichment (default: 30)
        max_tokens: Maximum tokens per chunk (default: 1024)

    Returns:
        List of enriched chunks ready for upload to Morphik
    """
    # Get Anthropic API key
    anthropic_api_key = os.getenv('ANTHROPIC_API_KEY')
    if not anthropic_api_key:
        raise ValueError("ANTHROPIC_API_KEY environment variable is required")

    # Clean the markdown file before processing
    # EdgarTools generates tables with multi-line headers that confuse Docling
    exhibit_path_obj = Path(exhibit_path)
    raw_markdown = exhibit_path_obj.read_text(encoding='utf-8')
    cleaned_markdown = clean_markdown_tables(raw_markdown)

    # Write cleaned markdown to a temporary file for chunking
    cleaned_path = exhibit_path_obj.parent / f"{exhibit_path_obj.stem}_cleaned.md"
    cleaned_path.write_text(cleaned_markdown, encoding='utf-8')

    # Build 10-Q-specific metadata
    doc_metadata = {
        "source_file": exhibit_path,
        "document_name": Path(exhibit_path).stem,
        "document_type": "sec_10q",
        "ticker": ticker,
        "company_name": company_name,
        "sector": sector,
        "filing_date": filing_date,
        "calendar_year": calendar_year,
        "calendar_quarter": calendar_quarter,
        "period_end_date": period_end_date,
        "accession_number": accession_number,
        "exhibit_type": exhibit_type,
        "exhibit_name": exhibit_name,
    }

    try:
        # Use shared chunking utility on cleaned markdown
        chunks = chunking.prepare_single_document(
            str(cleaned_path),
            anthropic_api_key,
            doc_metadata=doc_metadata,
            max_concurrent=max_concurrent,
            max_tokens=max_tokens
        )
        return chunks
    finally:
        # Clean up temporary file
        if cleaned_path.exists():
            cleaned_path.unlink()


def prepare_10q_filing(
    filing_dir: str,
    ticker: str,
    company_name: str,
    sector: str,
    filing_date: str,
    calendar_year: int,
    calendar_quarter: int,
    period_end_date: str,
    accession_number: str,
    max_concurrent: int = 30,
    max_tokens: int = 1024
) -> List[Dict[str, Any]]:
    """
    Prepare ALL exhibits from a single 10-Q filing in PARALLEL

    This is the key optimization for 10-Qs: instead of processing exhibits
    sequentially like 8-Ks, we process ALL exhibits concurrently.

    Process:
    1. Find all exhibit files (main.md, ex_31.1.md, etc.)
    2. Process ALL exhibits in parallel using ThreadPoolExecutor
    3. Return flattened list of all enriched chunks from all exhibits

    Args:
        filing_dir: Path to filing directory (e.g., data/AAPL/2025/2025-05-01/)
        ticker: Stock ticker symbol
        company_name: Company name
        sector: Company sector
        filing_date: Date of filing (ISO format)
        calendar_year: Calendar year
        calendar_quarter: Calendar quarter (1-4)
        period_end_date: Last day of the quarter covered by this 10-Q (ISO format)
        accession_number: SEC accession number
        max_concurrent: Max concurrent API calls for enrichment (default: 30)
        max_tokens: Maximum tokens per chunk (default: 1024)

    Returns:
        Flattened list of all enriched chunks from all exhibits
    """
    filing_dir_path = Path(filing_dir)
    if not filing_dir_path.exists():
        raise ValueError(f"Filing directory not found: {filing_dir}")

    # Find all markdown files (exhibits)
    exhibit_files = sorted(filing_dir_path.glob("*.md"))
    if not exhibit_files:
        raise ValueError(f"No markdown files found in {filing_dir}")

    print(f"  Found {len(exhibit_files)} exhibits to process in parallel")

    # Helper to determine exhibit type and name
    def get_exhibit_info(filename: str) -> tuple:
        """Determine exhibit type and name from filename"""
        if filename == "main.md":
            return "main_form", "Main 10-Q Form"
        elif '31.1' in filename or '31_1' in filename:
            return "certification_302", "Section 302 Certification (CEO)"
        elif '31.2' in filename or '31_2' in filename:
            return "certification_302", "Section 302 Certification (CFO)"
        elif '32.1' in filename or '32_1' in filename:
            return "certification_906", "Section 906 Certification (CEO)"
        elif '32.2' in filename or '32_2' in filename:
            return "certification_906", "Section 906 Certification (CFO)"
        else:
            # Generic exhibit
            return "exhibit", f"Exhibit {filename.replace('.md', '')}"

    # Process ALL exhibits in parallel
    all_chunks = []
    with ThreadPoolExecutor(max_workers=len(exhibit_files)) as executor:
        # Submit all exhibit processing tasks
        future_to_file = {}
        for exhibit_file in exhibit_files:
            exhibit_type, exhibit_name = get_exhibit_info(exhibit_file.name)

            future = executor.submit(
                prepare_10q_exhibit,
                exhibit_path=str(exhibit_file),
                ticker=ticker,
                company_name=company_name,
                sector=sector,
                filing_date=filing_date,
                calendar_year=calendar_year,
                calendar_quarter=calendar_quarter,
                period_end_date=period_end_date,
                accession_number=accession_number,
                exhibit_type=exhibit_type,
                exhibit_name=exhibit_name,
                max_concurrent=max_concurrent,
                max_tokens=max_tokens
            )
            future_to_file[future] = exhibit_file.name

        # Collect results as they complete
        for future in as_completed(future_to_file):
            filename = future_to_file[future]
            try:
                chunks = future.result()
                all_chunks.extend(chunks)
                print(f"✓ {filename}: {len(chunks)} chunks")
            except Exception as e:
                print(f"✗ {filename}: Error - {e}")
                continue

    print(f"Total chunks from all exhibits: {len(all_chunks)}")
    return all_chunks


########################################################################
## Example Usage (uncomment to run in REPL)
########################################################################
#
# # Test with a single filing (AAPL Q2 FY2025)
# from pipelines.sec_10q import ingestion
#
# ticker = "AAPL"
# filing_date_str = "2025-05-01"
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
#
# # Run transformation (ALL exhibits processed in parallel)
# all_chunks = prepare_10q_filing(
#     filing_dir=str(filing_dir),
#     ticker=ticker,
#     company_name=record['name'],
#     sector=record['sector'],
#     filing_date=record['filing_date'].isoformat(),
#     fiscal_year=record['fiscal_year'],
#     fiscal_quarter=record['fiscal_quarter'],
#     calendar_year=record['calendar_year'],
#     calendar_quarter=record['calendar_quarter'],
#     period_end_date=record['period_end_date'].isoformat(),
#     accession_number=record['accession_number'],
#     max_concurrent=30,
#     max_tokens=1024
# )
#
# # Show results
# print(f"Total chunks: {len(all_chunks)}")
# print(f"Sample metadata: {all_chunks[0]['metadata']}")
