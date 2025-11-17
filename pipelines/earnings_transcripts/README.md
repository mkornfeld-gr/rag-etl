# Earnings Transcripts Pipeline

Pipeline for ingesting, transforming, and uploading earnings call transcripts to Morphik vector database.

## Overview

This pipeline:
1. **Ingests** earnings transcripts from the FMP API
2. **Transforms** transcripts using Docling (structural chunking) + Claude (semantic enrichment)
3. **Uploads** enriched chunks to Morphik for vector search

## Architecture

```
earnings_transcripts/
├── ingestion.py       # Download transcripts from FMP API
├── transformation.py  # Chunk + enrich with Docling + Claude
├── upload.py          # Upload to Morphik (parallel chunks)
├── pipeline.py        # Orchestrator (main entry point)
├── metadata.ddb       # DuckDB metadata database
└── data/              # Raw transcript storage
    └── YEAR/QUARTER/TICKER.md
```

## Setup

### Prerequisites

1. **Environment Variables** (in `.env`):
   ```bash
   PROJECT_ROOT=/path/to/rag-etl
   FMP_API_KEY=your_fmp_api_key
   ANTHROPIC_API_KEY=your_anthropic_api_key
   MORPHIK_URI=optional_morphik_uri  # Leave empty for localhost:8000
   ```

2. **Dependencies**: Install from `pyproject.toml`

### Initial Setup

```python
from pipelines.earnings_transcripts import pipeline

# 1. Create metadata database
pipeline.setup_pipeline()

# 2. Download historical transcripts
pipeline.backfill()

# 3. Upload to Morphik
pipeline.upload_all(limit=10)  # Test with 10 first
```

## Usage

### Regular Incremental Updates

Run this daily/weekly to check for new transcripts:

```python
from pipelines.earnings_transcripts import pipeline

pipeline.run_incremental_update()
```

This will:
1. Check FMP API for new earnings transcripts
2. Download any new transcripts
3. Upload to Morphik

### Manual Operations

#### Add a Specific Ticker

```python
pipeline.add_ticker('NVDA', download=True, upload_transcript=True)
```

#### Download Transcripts Only

```python
from pipelines.earnings_transcripts import ingestion

# Download for specific tickers
ingestion.download_bulk_transcripts(
    api_key=os.getenv('FMP_API_KEY'),
    tickers=['AAPL', 'MSFT'],
    skip_existing=True
)
```

#### Upload Transcripts Only

```python
from pipelines.earnings_transcripts import upload

# Upload for specific tickers
upload.upload_transcripts_sequential(
    tickers=['AAPL', 'MSFT'],
    skip_existing=True,
    max_concurrent_enrichment=30,
    max_concurrent_uploads=5
)
```

#### Retry Failed Uploads

```python
pipeline.retry_failed_uploads()
```

#### Delete and Re-upload a Ticker

```python
from pipelines.earnings_transcripts import upload
from morphik import Morphik

with Morphik(is_local=True) as morphik:
    # Delete all documents for ticker
    upload.delete_ticker_documents('AAPL', morphik, dry_run=False)

# Re-upload
upload.upload_transcripts_sequential(
    tickers=['AAPL'],
    skip_existing=False
)
```

## How It Works

### Ingestion (`ingestion.py`)

- **Data Source**: FMP API
- **Company Universe**: SP500 (can be extended to SP1500)
- **Time Range**: 2025+ (configurable)
- **Storage**: Raw markdown files in `data/YEAR/QUARTER/TICKER.md`
- **Metadata**: DuckDB database tracks download/upload status

### Transformation (`transformation.py`)

1. **Structural Chunking** (Docling):
   - Uses HybridChunker with HuggingFace tokenizer
   - Max 512 tokens per chunk
   - Preserves document structure (headings, sections)

2. **Semantic Enrichment** (Claude):
   - Claude Haiku with prompt caching
   - Adds contextual summary to each chunk
   - Parallel processing across chunks (async)

3. **Output**: Enriched chunks with:
   - `text_to_embed`: Semantic context + docling context
   - `original_text`: Raw chunk text
   - `metadata`: Earnings-specific metadata (ticker, date, quarter, etc.)

### Upload (`upload.py`)

- **Destination**: Morphik vector database
- **Folder**: `earnings_transcripts`
- **Embeddings**: OpenAI text-embedding-3-small (handled by Morphik)
- **Parallelization**: Chunks uploaded concurrently (ThreadPoolExecutor)
- **Sequential Documents**: One transcript at a time to avoid rate limits
- **Metadata Tracking**: Updates `metadata.ddb` after each upload

## Performance Tuning

### Enrichment Concurrency

```python
# More concurrent Claude API calls (faster, but may hit rate limits)
pipeline.run_incremental_update(max_concurrent_enrichment=50)

# Fewer concurrent calls (slower, but safer)
pipeline.run_incremental_update(max_concurrent_enrichment=10)
```

### Upload Concurrency

```python
# More concurrent chunk uploads (faster)
upload.upload_transcripts_sequential(
    max_concurrent_uploads=10,
    delay_between_chunks=0.05
)

# Fewer concurrent uploads (safer for rate limits)
upload.upload_transcripts_sequential(
    max_concurrent_uploads=3,
    delay_between_chunks=0.5
)
```

### Delays

```python
upload.upload_transcripts_sequential(
    delay_between_chunks=0.1,        # Delay between chunk batches
    delay_between_transcripts=2.0    # Delay between documents
)
```

## Metadata Schema

The `metadata.ddb` database tracks:

| Column | Type | Description |
|--------|------|-------------|
| ticker | String | Stock ticker symbol |
| name | String | Company name |
| sector | String | Company sector |
| transcript_date | Date | Date of transcript |
| transcript_year | Integer | Year of transcript |
| transcript_quarter | Integer | Quarter (1-4) |
| fiscal_year | Integer | Fiscal year |
| fiscal_quarter | Integer | Fiscal quarter |
| transcript_path | String | Path to downloaded file |
| download_timestamp | Datetime | When downloaded |
| upload_timestamp | Datetime | When uploaded to Morphik |
| deleted_timestamp | Datetime | When deleted from Morphik |
| last_updated | Datetime | Last metadata update |
| errors | String | Error messages if any |

## Querying Metadata

```python
from shared import metadata_manager
from pipelines.earnings_transcripts import ingestion

# Get all transcripts
df = metadata_manager.query_metadata(ingestion.METADATA_DB_PATH)

# Get pending uploads
df_pending = metadata_manager.query_metadata(
    ingestion.METADATA_DB_PATH,
    "SELECT * FROM metadata WHERE download_timestamp IS NOT NULL AND upload_timestamp IS NULL"
)

# Get failed uploads
df_failed = metadata_manager.query_metadata(
    ingestion.METADATA_DB_PATH,
    "SELECT * FROM metadata WHERE errors IS NOT NULL"
)

# Count by sector
df_by_sector = metadata_manager.query_metadata(
    ingestion.METADATA_DB_PATH,
    "SELECT sector, COUNT(*) as count FROM metadata GROUP BY sector"
)
```

## Troubleshooting

### Failed Downloads

Check `errors` column in metadata:
```python
df_errors = metadata_manager.query_metadata(
    ingestion.METADATA_DB_PATH,
    "SELECT ticker, transcript_date, errors FROM metadata WHERE errors IS NOT NULL"
)
print(df_errors)
```

### Failed Uploads

Retry with:
```python
pipeline.retry_failed_uploads()
```

### Rate Limiting

If you hit rate limits:
1. Reduce `max_concurrent_enrichment` (Claude API)
2. Reduce `max_concurrent_uploads` (Morphik)
3. Increase delays (`delay_between_chunks`, `delay_between_transcripts`)

### Missing Transcripts

Some companies may not have transcripts available:
```python
# Check which tickers have no transcripts downloaded
df_no_data = metadata_manager.query_metadata(
    ingestion.METADATA_DB_PATH,
    "SELECT ticker, COUNT(*) as count FROM metadata WHERE download_timestamp IS NULL GROUP BY ticker"
)
```

## Future Enhancements

- [ ] Add SP1500 support
- [ ] Historical transcripts (pre-2025)
- [ ] Automatic scheduling (cron/Airflow)
- [ ] Monitoring and alerting
- [ ] Incremental re-enrichment (update old transcripts with new context)
