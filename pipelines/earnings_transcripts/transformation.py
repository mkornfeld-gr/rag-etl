"""
Earnings Transcripts Pipeline - Transformation

Handles:
- Chunking transcripts using Docling
- Enriching chunks with Claude semantic context
- Preparing chunks for upload to Morphik

Uses shared chunking utilities with earnings-specific metadata.
"""
import os
from pathlib import Path
from typing import List, Dict, Any
from dotenv import load_dotenv

load_dotenv()
# Import shared utilities
import sys
sys.path.insert(0, str(Path(__file__).parent.parent.parent))
from shared import chunking


def prepare_transcript(
    transcript_path: str,
    ticker: str,
    company_name: str,
    sector: str,
    transcript_date: str,
    transcript_year: int,
    transcript_quarter: int,
    fiscal_year: int,
    fiscal_quarter: int,
    max_concurrent: int = 30
) -> List[Dict[str, Any]]:
    """
    Prepare a single earnings transcript for upload

    Chunks the transcript, enriches with semantic context, and adds
    earnings-specific metadata.

    Args:
        transcript_path: Path to the transcript file
        ticker: Stock ticker symbol
        company_name: Company name
        sector: Company sector
        transcript_date: Date of transcript (ISO format)
        transcript_year: Year of transcript
        transcript_quarter: Quarter of transcript (1-4)
        fiscal_year: Fiscal year
        fiscal_quarter: Fiscal quarter (1-4)
        max_concurrent: Max concurrent API calls for enrichment (default: 30)

    Returns:
        List of enriched chunks ready for upload to Morphik
    """
    # Get Anthropic API key
    anthropic_api_key = os.getenv('ANTHROPIC_API_KEY')
    if not anthropic_api_key:
        raise ValueError("ANTHROPIC_API_KEY environment variable is required")

    # Build earnings-specific metadata
    doc_metadata = {
        "source_file": transcript_path,
        "document_name": Path(transcript_path).stem,
        "document_type": "earnings_transcript",
        "ticker": ticker,
        "company_name": company_name,
        "sector": sector,
        "transcript_date": transcript_date,
        "transcript_year": transcript_year,
        "transcript_quarter": transcript_quarter,
        "fiscal_year": fiscal_year,
        "fiscal_quarter": fiscal_quarter,
    }

    # Use shared chunking utility
    return chunking.prepare_single_document(
        transcript_path,
        anthropic_api_key,
        doc_metadata=doc_metadata,
        max_concurrent=max_concurrent
    )
