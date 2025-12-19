from pathlib import Path
from pipelines.sec_10q import transformation
import json

# Find an AAPL filing (adjust the path to match your actual filing)
filing_dir = Path("data-dev/sec-10q/AAPL/2025/2025-08-01")  # Replace with actual date

# Or query metadata to find a filing path
import duckdb
con = duckdb.connect('pipelines/sec_10q/metadata.ddb')
result = con.execute("SELECT ticker, filing_date, file_path, sections FROM metadata WHERE ticker = 'AAPL' AND download_timestamp IS NOT NULL LIMIT 1").fetchall()
con.close()

if result:
    ticker, filing_date, file_path, sections = result[0]
    print(f"Testing filing: {ticker} - {filing_date}")
    print(f"Sections: {json.loads(sections) if sections else []}")
    filing_dir = Path(file_path).parent
# Run chunking and enrichment
    chunks = transformation.prepare_10q_filing(
      filing_dir=str(filing_dir),
      ticker=ticker,
      company_name="Apple Inc.",
      sector="Technology",
      filing_date=str(filing_date),
      fiscal_year=2025,
      fiscal_quarter="Q1",
      calendar_year=2025,
      calendar_quarter="Q1",
      period_end_date="2025-03-29",
      accession_number="0000320193-25-000077",
      max_concurrent=25,  # Lower concurrency for testing
      max_tokens=512
    )
# Examine results
    print(f"\nTotal chunks: {len(chunks)}")
    print(f"\nFirst chunk:")
    print(json.dumps(chunks[0], indent=2))
    print(f"\nChunk metadata keys: {chunks[0]['metadata'].keys()}")


