import pyarrow.parquet as pq
import pyarrow as pa
import pandas as pd
import os

# --- CONFIG ---
INPUT_FILE = "data/merged/mnq_1s_2021_2025.parquet"
OUTPUT_FILE = "data/merged/mnq_1s_2021_2025_CLEAN.parquet"
CHUNK_SIZE = 1_000_000  # Process 1 million rows at a time to save RAM
# --------------

def clean_duplicates_streaming():
    print(f"Opening {INPUT_FILE}...")
    parquet_file = pq.ParquetFile(INPUT_FILE)
    schema = parquet_file.schema.to_arrow_schema()
    
    # Track the last timestamp we wrote to detect overlap between chunks
    last_ts = None
    total_rows_in = 0
    total_rows_out = 0

    with pq.ParquetWriter(OUTPUT_FILE, schema, compression='snappy') as writer:
        
        # Iterate over row groups (chunks)
        for i in range(parquet_file.num_row_groups):
            # Read a chunk
            table = parquet_file.read_row_group(i)
            df = table.to_pandas()
            total_rows_in += len(df)
            
            # 1. Drop duplicates inside this chunk
            df = df.drop_duplicates(subset=["ts_utc"], keep="last")
            
            # 2. Drop overlap with previous chunk
            # If the first timestamp of this chunk <= last timestamp written, drop it
            if last_ts is not None:
                df = df[df["ts_utc"] > last_ts]
            
            # If chunk is empty after filtering, skip it
            if df.empty:
                continue

            # Update tracker
            last_ts = df["ts_utc"].iloc[-1]
            total_rows_out += len(df)
            
            # Write cleaned chunk
            clean_table = pa.Table.from_pandas(df, schema=schema)
            writer.write_table(clean_table)
            
            print(f"  > Processed chunk {i+1}/{parquet_file.num_row_groups} | Saved: {len(df):,} rows")

    print("-" * 40)
    print("✅ CLEANING COMPLETE")
    print(f"Original Rows: {total_rows_in:,}")
    print(f"Clean Rows:    {total_rows_out:,}")
    print(f"Dropped:       {total_rows_in - total_rows_out:,} duplicates")
    print(f"Saved to:      {OUTPUT_FILE}")
    print("-" * 40)
    
    # Overwrite the old file with the clean one to keep things simple
    os.replace(OUTPUT_FILE, INPUT_FILE)
    print(f"🔄 Replaced original file with clean version.")

if __name__ == "__main__":
    clean_duplicates_streaming()