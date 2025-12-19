"""
SEC 10-K Pipeline

A complete pipeline for ingesting, transforming, and uploading annual 10-K filings.

Key Features:
- EdgarTools-based ingestion
- Exhibit-level parallelization (ALL exhibits processed concurrently)
- Fiscal year tracking
- Incremental updates
- Metadata-driven processing

Example usage:
    from pipelines.sec_10k import pipeline

    # Run full pipeline
    pipeline.run_full_pipeline(
        fmp_api_key='your_key',
        tickers=['AAPL'],
        limit=3
    )

    # Incremental update (check for new filings)
    pipeline.run_incremental_update(
        fmp_api_key='your_key',
        lookback_days=14
    )
"""

# Export main pipeline functions
from pipelines.sec_10k.pipeline import (
    run_full_pipeline,
    run_ingestion_only,
    run_upload_only,
    run_incremental_update,
    retry_failed_downloads,
    delete_and_reupload_ticker
)

# Export individual modules for advanced usage
from pipelines.sec_10k import ingestion, transformation, upload

__all__ = [
    # Main pipeline functions
    'run_full_pipeline',
    'run_ingestion_only',
    'run_upload_only',
    'run_incremental_update',
    'retry_failed_downloads',
    'delete_and_reupload_ticker',

    # Modules
    'ingestion',
    'transformation',
    'upload'
]
