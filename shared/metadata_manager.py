"""
Shared metadata management utilities

Provides functions for:
- Querying and updating DuckDB metadata databases
- Managing timestamps and error tracking
- Common metadata patterns across pipelines

Each pipeline has its own metadata.ddb database, but uses these shared patterns.
"""
import duckdb
import polars as pl
import pytz
from datetime import datetime
from typing import Dict, Any, Optional, List


def get_current_timestamp(timezone: str = 'US/Eastern') -> datetime:
    """
    Returns current timestamp in configured timezone

    Args:
        timezone: Timezone string (default: 'US/Eastern')

    Returns:
        Current timestamp in specified timezone
    """
    return datetime.now(pytz.timezone(timezone))


def query_metadata(db_path: str, query: str = 'SELECT * FROM metadata') -> pl.DataFrame:
    """
    Query a metadata DuckDB database

    Args:
        db_path: Path to the metadata.ddb file
        query: SQL query to execute (default: SELECT *)

    Returns:
        Polars DataFrame with query results
    """
    con = duckdb.connect(db_path)
    df = con.execute(query).pl()
    con.close()
    return df


def update_metadata(
    db_path: str,
    update_dict: Dict[str, Any],
    where_clause: str,
    timezone: str = 'US/Eastern'
) -> None:
    """
    Update metadata in DuckDB database

    Args:
        db_path: Path to the metadata.ddb file
        update_dict: Dictionary of column:value pairs to update
        where_clause: WHERE clause for the update (e.g., "ticker = 'AAPL'")
        timezone: Timezone for timestamps (default: 'US/Eastern')
    """
    # Add last_updated timestamp
    update_dict['last_updated'] = get_current_timestamp(timezone).isoformat()

    # Build SET clause
    set_clause = ', '.join([
        f"{col} = {_format_value(val)}" for col, val in update_dict.items()
    ])

    # Execute update
    con = duckdb.connect(db_path)
    con.execute(f"""
        UPDATE metadata
        SET {set_clause}
        WHERE {where_clause}
    """)
    con.close()


def update_upload_success(
    db_path: str,
    identifier: str,
    identifier_column: str = 'transcript_path',
    timezone: str = 'US/Eastern'
) -> None:
    """
    Update metadata after successful upload

    Sets upload_timestamp, clears errors, updates last_updated.

    Args:
        db_path: Path to the metadata.ddb file
        identifier: Value to match (e.g., file path or document ID)
        identifier_column: Column to match on (default: 'transcript_path')
        timezone: Timezone for timestamps (default: 'US/Eastern')
    """
    current_time = get_current_timestamp(timezone).isoformat()
    safe_identifier = identifier.replace("'", "''")

    con = duckdb.connect(db_path)
    con.execute(f"""
        UPDATE metadata
        SET upload_timestamp = '{current_time}',
            last_updated = '{current_time}',
            errors = NULL
        WHERE {identifier_column} = '{safe_identifier}'
    """)
    con.close()


def update_upload_failure(
    db_path: str,
    identifier: str,
    error: str,
    identifier_column: str = 'transcript_path',
    timezone: str = 'US/Eastern'
) -> None:
    """
    Update metadata after failed upload

    Sets error message, updates last_updated.

    Args:
        db_path: Path to the metadata.ddb file
        identifier: Value to match (e.g., file path or document ID)
        error: Error message
        identifier_column: Column to match on (default: 'transcript_path')
        timezone: Timezone for timestamps (default: 'US/Eastern')
    """
    current_time = get_current_timestamp(timezone).isoformat()
    safe_identifier = identifier.replace("'", "''")
    safe_error = error.replace("'", "''")

    con = duckdb.connect(db_path)
    con.execute(f"""
        UPDATE metadata
        SET last_updated = '{current_time}',
            errors = '{safe_error}'
        WHERE {identifier_column} = '{safe_identifier}'
    """)
    con.close()


def update_download_success(
    db_path: str,
    identifier: str,
    file_path: str,
    identifier_column: str,
    timezone: str = 'US/Eastern'
) -> None:
    """
    Update metadata after successful download

    Sets download_timestamp, transcript_path, clears errors, updates last_updated.

    Args:
        db_path: Path to the metadata.ddb file
        identifier: Value to match (e.g., ticker + date)
        file_path: Path where file was downloaded
        identifier_column: Column to match on
        timezone: Timezone for timestamps (default: 'US/Eastern')
    """
    current_time = get_current_timestamp(timezone).isoformat()
    safe_identifier = identifier.replace("'", "''")
    safe_path = file_path.replace("'", "''")

    con = duckdb.connect(db_path)
    con.execute(f"""
        UPDATE metadata
        SET download_timestamp = '{current_time}',
            transcript_path = '{safe_path}',
            last_updated = '{current_time}',
            errors = NULL
        WHERE {identifier_column} = '{safe_identifier}'
    """)
    con.close()


def bulk_update_from_dataframe(
    db_path: str,
    df_updates: pl.DataFrame,
    key_cols: List[str],
    timezone: str = 'US/Eastern'
) -> None:
    """
    Bulk update metadata from a Polars DataFrame

    Useful for updating multiple records after batch operations.

    Args:
        db_path: Path to the metadata.ddb file
        df_updates: DataFrame with updates (must include key columns)
        key_cols: List of column names to use as join keys
        timezone: Timezone for timestamps (default: 'US/Eastern')
    """
    # Add last_updated if not present
    if 'last_updated' not in df_updates.columns:
        df_updates = df_updates.with_columns(
            pl.lit(get_current_timestamp(timezone)).alias('last_updated')
        )

    # Build SET clause for non-key columns
    update_cols = [c for c in df_updates.columns if c not in key_cols]
    set_clause = ', '.join([f"{c} = df_updates.{c}" for c in update_cols])

    # Build WHERE clause
    where_clause = ' AND '.join([f"metadata.{c} = df_updates.{c}" for c in key_cols])

    # Execute update
    con = duckdb.connect(db_path)
    con.execute(f"""
        UPDATE metadata
        SET {set_clause}
        FROM df_updates
        WHERE {where_clause}
    """)
    con.close()


def insert_new_records(
    db_path: str,
    df_new: pl.DataFrame
) -> None:
    """
    Insert new records into metadata database

    Args:
        db_path: Path to the metadata.ddb file
        df_new: DataFrame with new records to insert
    """
    con = duckdb.connect(db_path)
    con.execute("INSERT INTO metadata SELECT * FROM df_new")
    con.close()


def _format_value(val: Any) -> str:
    """
    Format a value for SQL query

    Args:
        val: Value to format

    Returns:
        SQL-formatted string
    """
    if val is None:
        return 'NULL'
    elif isinstance(val, str):
        return f"'{val.replace("'", "''")}'"
    elif isinstance(val, (int, float)):
        return str(val)
    elif isinstance(val, datetime):
        return f"'{val.isoformat()}'"
    else:
        return f"'{str(val).replace("'", "''")}'"
