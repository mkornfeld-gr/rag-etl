"""
EdgarTools client utilities for SEC filings (8-K, 10-Q, 10-K)

Provides functions for:
- Fetching filings by accession number
- Converting filings to markdown
- Extracting structured 8-K items, 10-Q data, and 10-K data
- Extracting press releases
- Saving filings to disk
"""
from edgar import Company, get_filings, set_identity, Filing
from pathlib import Path
from typing import Dict, List, Any, Optional
import os
import json


def initialize_edgar_identity():
    """
    Initialize SEC identity (required by SEC)
    Uses EDGAR_IDENTITY environment variable or falls back to default.
    Format: "Your Name your.email@example.com"
    """
    identity = os.getenv('EDGAR_IDENTITY', 'RAG ETL Pipeline rag-etl@morphik.ai')
    set_identity(identity)
    return identity


def get_filing_by_accession(accession_number: str) -> Optional[Filing]:
    """
    Get filing by accession number
    Args:
        accession_number: SEC accession number (e.g., "0000320193-25-000077")
    Returns:
        Filing object or None if not found or not supported form type
        Supports: 8-K, 8-K/A, 6-K, 10-Q, 10-Q/A, 10-K, 10-K/A
    """
    try:
        filing = get_filings().get(accession_number)
        if filing and filing.form in ['8-K', '8-K/A', '6-K', '10-Q', '10-Q/A', '10-K', '10-K/A']:
            return filing
        return None
    except Exception as e:
        print(f"Error fetching {accession_number}: {e}")
        return None


def get_filing_markdown(filing: Filing) -> str:
    """
    Get filing content as markdown
    Args:
        filing: Filing object
    Returns:
        Markdown string
    """
    return filing.markdown()


def extract_8k_items(filing: Filing) -> List[str]:
    """
    Extract list of 8-K item numbers present in this filing

    Args:
        filing: Filing object

    Returns:
        List of item numbers as strings (e.g., ["2.02", "9.01"])
    """
    try:
        eight_k = filing.obj()
        return eight_k.items if hasattr(eight_k, 'items') else []
    except Exception as e:
        print(f"Error extracting items from {filing.accession_number}: {e}")
        return []


def has_press_release(filing: Filing) -> bool:
    """
    Check if filing has press release(s)
    Args:
        filing: Filing object

    Returns:
        True if filing has press release(s), False otherwise
    """
    try:
        eight_k = filing.obj()
        return eight_k.has_press_release if hasattr(eight_k, 'has_press_release') else False
    except Exception as e:
        print(f"Error checking press release for {filing.accession_number}: {e}")
        return False


def extract_press_releases(filing: Filing) -> List[Dict[str, Any]]:
    """
    Extract press releases from 8-K filing
    Args:
        filing: Filing object
    Returns:
        List of dictionaries with press release info:
        - description: Exhibit description
        - document: Filename
        - url: Direct URL
        - text: Press release content as plain text (full content, no truncation)
    """
    try:
        eight_k = filing.obj()
        if not eight_k.has_press_release:
            return []
        releases = []
        for pr in eight_k.press_releases:
            # Get full text content (no truncation)
            pr_text = pr.text()
            releases.append({
                'description': pr.description,
                'document': pr.document,
                'url': pr.url,
                'text': pr_text
            })
        return releases
    except Exception as e:
        print(f"Error extracting press releases from {filing.accession_number}: {e}")
        return []


def save_filing_exhibits_as_markdown(
    filing: Filing,
    filing_dir: Path
) -> List[Dict[str, Any]]:
    """
    Save ALL exhibits from an 8-K filing (complete archive)

    Saves every non-binary attachment including:
    - Main 8-K form
    - Individual items (Item 2.02, etc.)
    - Press releases (EX-99.x)
    - All other exhibits (XBRL, supplemental docs, etc.)

    Args:
        filing: Filing object
        filing_dir: Directory for this specific filing (e.g., data/AAPL/2025/2025-10-30/)

    Returns:
        List of dictionaries with exhibit info:
        - exhibit_ref: Reference number (e.g., "8-K", "Item 2.02", "EX-99.1")
        - exhibit_name: Human-readable name
        - exhibit_type: Normalized type
        - file_path: Path to saved file
        - file_size: Size in characters/bytes
    """
    filing_dir = Path(filing_dir)
    filing_dir.mkdir(parents=True, exist_ok=True)

    exhibits_saved = []
    eight_k = filing.obj()

    # 1. Save main 8-K form (complete document as markdown)
    main_markdown = filing.markdown()
    main_path = filing_dir / "main.md"
    main_path.write_text(main_markdown, encoding='utf-8')

    exhibits_saved.append({
        'exhibit_ref': filing.form,
        'exhibit_name': 'Main Form',
        'exhibit_type': 'main_form',
        'file_path': str(main_path),
        'file_size': len(main_markdown)
    })

    # 2. Save individual 8-K items (Item 2.02, Item 8.01, etc.)
    for item in eight_k.items:
        item_content = eight_k[item]
        if item_content:
            # Extract item number (e.g., "Item 2.02" -> "2.02")
            item_num = item.replace("Item ", "")
            item_description = STANDARD_8K_ITEMS.get(item_num, "Unknown")

            # Save item
            item_path = filing_dir / f"item_{item_num}.md"
            item_path.write_text(item_content, encoding='utf-8')

            exhibits_saved.append({
                'exhibit_ref': item,
                'exhibit_name': item_description,
                'exhibit_type': 'item',
                'file_path': str(item_path),
                'file_size': len(item_content)
            })

    # 3. Save press releases as plain text in .md files (EX-99.1, etc.)
    if eight_k.has_press_release:
        for i, pr in enumerate(eight_k.press_releases):
            # Get full text content (no truncation, RAG-ready)
            # Use .text() instead of .to_markdown() to avoid table truncation
            pr_text = pr.text()

            # Determine exhibit reference (e.g., "EX-99.1")
            exhibit_ref = pr.description if pr.description else f"EX-99.{i+1}"

            # Save press release as .md file
            pr_path = filing_dir / f"pr_{i+1}.md"
            pr_path.write_text(pr_text, encoding='utf-8')

            exhibits_saved.append({
                'exhibit_ref': exhibit_ref,
                'exhibit_name': 'Press Release',
                'exhibit_type': 'press_release',
                'file_path': str(pr_path),
                'file_size': len(pr_text)
            })

    # Note: We skip XBRL files (EX-101.*, XML, XSD, XLSX, HTML, JS, CSS, JSON, ZIP)
    # These are machine-readable financial data and rendering files - not useful for RAG
    # Everything we need for RAG is already in main.md, pr_*.md, and item_*.md

    return exhibits_saved


def get_filing_metadata(filing: Filing) -> Dict[str, Any]:
    """
    Extract comprehensive metadata from filing

    Args:
        filing: Filing object

    Returns:
        Dictionary with filing metadata
    """
    try:
        eight_k = filing.obj()

        return {
            'accession_number': filing.accession_number,
            'form': filing.form,
            'cik': filing.cik,
            'company': filing.company,
            'filing_date': filing.filing_date,
            'period_of_report': eight_k.period_of_report if hasattr(eight_k, 'period_of_report') else None,
            'items': eight_k.items if hasattr(eight_k, 'items') else [],
            'has_press_release': eight_k.has_press_release if hasattr(eight_k, 'has_press_release') else False,
        }
    except Exception as e:
        print(f"Error extracting metadata from {filing.accession_number}: {e}")
        return {
            'accession_number': filing.accession_number,
            'form': filing.form,
            'cik': filing.cik,
            'company': filing.company,
            'filing_date': filing.filing_date,
            'items': [],
            'has_press_release': False,
        }


# Standard 8-K item descriptions for reference
STANDARD_8K_ITEMS = {
    "1.01": "Entry into Material Definitive Agreement",
    "1.02": "Termination of Material Definitive Agreement",
    "1.03": "Bankruptcy or Receivership",
    "1.04": "Mine Safety - Reporting of Shutdowns and Patterns of Violations",
    "2.01": "Completion of Acquisition or Disposition of Assets",
    "2.02": "Results of Operations and Financial Condition",
    "2.03": "Creation of Direct Financial Obligation",
    "2.04": "Triggering Events Accelerating Financial Obligations",
    "2.05": "Costs Associated with Exit or Disposal Activities",
    "2.06": "Material Impairments",
    "3.01": "Notice of Delisting or Listing Transfer",
    "3.02": "Unregistered Sales of Equity Securities",
    "3.03": "Material Modifications to Rights of Security Holders",
    "4.01": "Changes in Registrant's Certifying Accountant",
    "4.02": "Non-Reliance on Previously Issued Financial Statements",
    "5.01": "Changes in Control of Registrant",
    "5.02": "Departure/Election of Directors or Officers",
    "5.03": "Amendments to Articles of Incorporation or Bylaws",
    "5.04": "Temporary Suspension of Trading Under Employee Benefit Plans",
    "5.05": "Amendment to Registrant's Code of Ethics",
    "5.06": "Change in Shell Company Status",
    "5.07": "Submission of Matters to Vote of Security Holders",
    "5.08": "Shareholder Director Nominations",
    "7.01": "Regulation FD Disclosure",
    "8.01": "Other Events",
    "9.01": "Financial Statements and Exhibits"
}


########################################################################
## 10-Q Specific Functions
########################################################################

def get_10q_metadata(filing: Filing) -> Dict[str, Any]:
    """
    Extract 10-Q specific metadata

    Args:
        filing: Filing object (must be a 10-Q)

    Returns:
        Dictionary with 10-Q metadata including fiscal period information
    """
    try:
        ten_q = filing.obj()

        return {
            'accession_number': filing.accession_number,
            'form': filing.form,
            'cik': filing.cik,
            'company': filing.company,
            'filing_date': filing.filing_date,
            'fiscal_year': ten_q.fiscal_year if hasattr(ten_q, 'fiscal_year') else None,
            'fiscal_period': ten_q.fiscal_period if hasattr(ten_q, 'fiscal_period') else None,
            'period_of_report': ten_q.period_of_report if hasattr(ten_q, 'period_of_report') else None,
        }
    except Exception as e:
        print(f"Error extracting 10-Q metadata from {filing.accession_number}: {e}")
        return {
            'accession_number': filing.accession_number,
            'form': filing.form,
            'cik': filing.cik,
            'company': filing.company,
            'filing_date': filing.filing_date,
            'fiscal_year': None,
            'fiscal_period': None,
            'period_of_report': None,
        }


def save_10q_exhibits_as_markdown(
    filing: Filing,
    filing_dir: Path
) -> List[Dict[str, Any]]:
    """
    Save 10-Q/10-K filing as markdown

    Saves only the main document containing all sections (Item 1, Item 2, Item 7 MD&A, etc.).
    Docling's HybridChunker will intelligently break it up during transformation.

    Note: 10-Q/10-K objects don't expose external attachments through EdgarTools,
    and all content (MD&A, Risk Factors, Financial Statements, etc.) is included
    in the main markdown document.

    Args:
        filing: Filing object (must be a 10-Q or 10-K)
        filing_dir: Directory for this specific filing (e.g., data/AAPL/2025/2025-05-01/)

    Returns:
        List of dictionaries with exhibit info:
        - exhibit_ref: Reference number
        - exhibit_name: Human-readable name
        - exhibit_type: Normalized type
        - file_path: Path to saved file
        - file_size: Size in characters/bytes
    """
    filing_dir = Path(filing_dir)
    filing_dir.mkdir(parents=True, exist_ok=True)

    exhibits_saved = []

    # Save main 10-Q/10-K form (complete document as markdown)
    # This includes all sections: Item 1, Item 2, Item 7 (MD&A), Financial Statements, etc.
    main_markdown = filing.markdown()
    main_path = filing_dir / "main.md"
    main_path.write_text(main_markdown, encoding='utf-8')

    exhibits_saved.append({
        'exhibit_ref': filing.form,
        'exhibit_name': 'Main Form',
        'exhibit_type': 'main_form',
        'file_path': str(main_path),
        'file_size': len(main_markdown)
    })

    return exhibits_saved
