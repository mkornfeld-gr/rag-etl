#!/usr/bin/env python3
"""
Quick script to verify data paths are correctly configured
"""
import os
from pathlib import Path
from dotenv import load_dotenv

# Load environment
load_dotenv()

print("="*60)
print("DATA PATH VERIFICATION")
print("="*60)

# Check earnings transcripts
print("\n1. Earnings Transcripts Pipeline:")
print("-" * 60)
from pipelines.earnings_transcripts import ingestion as et_ingestion
print(f"DATA_DIR: {et_ingestion.DATA_DIR}")
print(f"Exists: {et_ingestion.DATA_DIR.exists()}")
if et_ingestion.DATA_DIR.exists():
    # Count some files
    md_files = list(et_ingestion.DATA_DIR.rglob('*.md'))
    print(f"Markdown files found: {len(md_files)}")
    if md_files:
        print(f"Sample file: {md_files[0]}")

# Check sec 8k
print("\n2. SEC 8-K Pipeline:")
print("-" * 60)
from pipelines.sec_8k import ingestion as sec_ingestion
print(f"DATA_DIR: {sec_ingestion.DATA_DIR}")
print(f"Exists: {sec_ingestion.DATA_DIR.exists()}")
if sec_ingestion.DATA_DIR.exists():
    # Count some files
    md_files = list(sec_ingestion.DATA_DIR.rglob('*.md'))
    print(f"Markdown files found: {len(md_files)}")
    if md_files:
        print(f"Sample file: {md_files[0]}")

# Check old directories
print("\n3. Old Data Directories (can be deleted):")
print("-" * 60)
old_et_dir = Path('pipelines/earnings_transcripts/data')
old_sec_dir = Path('pipelines/sec_8k/data')

print(f"Old earnings transcripts: {old_et_dir}")
print(f"  Exists: {old_et_dir.exists()}")
if old_et_dir.exists():
    old_md_files = list(old_et_dir.rglob('*.md'))
    print(f"  Files: {len(old_md_files)}")

print(f"\nOld SEC 8-K: {old_sec_dir}")
print(f"  Exists: {old_sec_dir.exists()}")
if old_sec_dir.exists():
    old_md_files = list(old_sec_dir.rglob('*.md'))
    print(f"  Files: {len(old_md_files)}")

print("\n" + "="*60)
print("VERIFICATION COMPLETE")
print("="*60)
