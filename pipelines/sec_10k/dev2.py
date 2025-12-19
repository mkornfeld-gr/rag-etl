#!/usr/bin/env python3
"""
SEC 10-K Pipeline Runner

Run this script step-by-step to populate metadata, download, and upload 10-K filings.
Follow the same workflow as 10-Qs.
"""

from edgar import Company, set_identity, get_filings
from pathlib import Path

# 1. Set your SEC identity (required)
set_identity("Your Name your.email@example.com")

# 2. Get a company (e.g., Apple)
company = Company("AAPL")
print(f"Company: {company.name}")

# 3. Get recent 10-K filings
filings = company.get_filings(form='10-K')
print(f"\nFound {len(filings)} 10-K filings")

# 4. Get the most recent 10-K
latest_10k = filings[0]
print(f"\nLatest 10-K:")
print(f"  Filing date: {latest_10k.filing_date}")
print(f"  Accession: {latest_10k.accession_number}")
print(f"  Form: {latest_10k.form}")




from pipelines.sec_10k import ingestion, upload
from dotenv import load_dotenv
import os
load_dotenv()


def step1_create_metadata(start_date='2024-01-01', end_date='2024-12-31'):
    """Step 1: Create metadata.ddb with all 10-K filings"""
    print("="*80)
    print("STEP 1: Creating metadata.ddb")
    print("="*80)
    fmp_api_key = os.getenv('FMP_API_KEY')
    if not fmp_api_key:
        raise ValueError("FMP_API_KEY not found in environment")
    ingestion.create_metadata_table(
        api_key=fmp_api_key,
        start_date=start_date,
        end_date=end_date
    )
    print("\nMetadata database created!")
step1_create_metadata('2024-11-01','2025-11-24')


def step2_inspect_metadata():
    """Step 2: Inspect the metadata to see what we have"""
    print("\n" + "="*80)
    print("STEP 2: Inspecting metadata")
    print("="*80)
    df = ingestion.query_metadata()
    print(f"\nTotal 10-K filings: {len(df)}")
    print(f"Unique tickers: {df.select('ticker').n_unique()}")
    print(f"Fiscal years: {df.select('fiscal_year').unique().sort('fiscal_year')}")
    print("\nSample filings:")
    print(df.head(10).select(['ticker', 'name', 'filing_date', 'fiscal_year', 'accession_number']))
    # Check download status
    df_pending = ingestion.query_metadata('SELECT * FROM metadata WHERE download_timestamp IS NULL')
    print(f"\nFilings pending download: {len(df_pending)}")
    df_downloaded = ingestion.query_metadata('SELECT * FROM metadata WHERE download_timestamp IS NOT NULL')
    print(f"Filings already downloaded: {len(df_downloaded)}")
    df_uploaded = ingestion.query_metadata('SELECT * FROM metadata WHERE upload_timestamp IS NOT NULL')
    print(f"Filings already uploaded: {len(df_uploaded)}")
    return df

step2_inspect_metadata()


def step3_download_all(tickers=None, max_workers=3):
    """Step 3: Download all 10-K files"""
    print("\n" + "="*80)
    print("STEP 3: Downloading 10-K files")
    print("="*80)
    ingestion.download_bulk_10ks(
        tickers=tickers,
        skip_existing=True,
        max_workers=max_workers
    )
    print("\nDownloads complete!")



from pipelines.sec_10k import ingestion

# Clear the error for AAPL 2024-11-01
import duckdb
con = duckdb.connect('pipelines/sec_10k/metadata.ddb')
con.execute("""
  UPDATE metadata
  SET errors = NULL,
      download_timestamp = NULL,
      last_updated = CURRENT_TIMESTAMP
  WHERE ticker = 'AAPL' AND filing_date = '2024-11-01'
""")
con.close()


step3_download_all(tickers=['AAPL'])

def step4_check_downloads():
    """Step 4: Check download status"""
    print("\n" + "="*80)
    print("STEP 4: Checking download status")
    print("="*80)
    df_downloaded = ingestion.query_metadata(
        'SELECT ticker, filing_date, file_path FROM metadata WHERE download_timestamp IS NOT NULL'
    )
    print(f"\nSuccessfully downloaded: {len(df_downloaded)}")
    df_errors = ingestion.query_metadata(
        'SELECT ticker, filing_date, errors FROM metadata WHERE errors IS NOT NULL'
    )
    print(f"Failed downloads: {len(df_errors)}")
    if len(df_errors) > 0:
        print("\nFailed filings:")
        print(df_errors)


def step5_upload_all(tickers=None, limit=None):
    """Step 5: Upload all downloaded filings to Morphik"""
    print("\n" + "="*80)
    print("STEP 5: Uploading to Morphik")
    print("="*80)
    upload.upload_10ks_sequential(
        tickers=tickers,
        limit=limit,
        skip_existing=True,
        max_concurrent_enrichment=25,
        max_concurrent_uploads=25,
        max_tokens=1024,
        is_local=True
    )
    print("\nUploads complete!")

upload.upload_10ks_sequential(
    tickers=None,
    skip_existing=True,
    max_concurrent_enrichment=25,
    max_concurrent_uploads=25,
    max_tokens=1024,
    is_local=True
)


def step6_check_uploads():
    """Step 6: Check upload status"""
    print("\n" + "="*80)
    print("STEP 6: Checking upload status")
    print("="*80)

    df_uploaded = ingestion.query_metadata(
        'SELECT ticker, filing_date, upload_timestamp FROM metadata WHERE upload_timestamp IS NOT NULL'
    )
    print(f"\n Successfully uploaded: {len(df_uploaded)}")

    df_pending = ingestion.query_metadata(
        'SELECT ticker, filing_date FROM metadata WHERE download_timestamp IS NOT NULL AND upload_timestamp IS NULL'
    )
    print(f"? Pending upload: {len(df_pending)}")

    df_errors = ingestion.query_metadata(
        'SELECT ticker, filing_date, errors FROM metadata WHERE errors IS NOT NULL AND upload_timestamp IS NULL'
    )
    print(f" Failed uploads: {len(df_errors)}")


if __name__ == "__main__":
    import sys

    if len(sys.argv) < 2:
        print("Usage: python dev.py [step]")
        print("\nAvailable steps:")
        print("  1 - Create metadata.ddb")
        print("  2 - Inspect metadata")
        print("  3 - Download all files")
        print("  4 - Check download status")
        print("  5 - Upload to Morphik")
        print("  6 - Check upload status")
        print("  all - Run all steps")
        print("\nExample: python dev.py 1")
        sys.exit(1)

    step = sys.argv[1]

    if step == '1':
        step1_create_metadata()
    elif step == '2':
        step2_inspect_metadata()
    elif step == '3':
        step3_download_all()
    elif step == '4':
        step4_check_downloads()
    elif step == '5':
        step5_upload_all()
    elif step == '6':
        step6_check_uploads()
    elif step == 'all':
        step1_create_metadata()
        step2_inspect_metadata()
        step3_download_all()
        step4_check_downloads()
        step5_upload_all()
        step6_check_uploads()
    else:
        print(f"Unknown step: {step}")
        sys.exit(1)
