import pandas as pd
import glob
import os
import pyarrow as pa
import pyarrow.parquet as pq

VENDOR_FILES = "data/standardized/vendor/*.parquet"
DXFEED_FILE  = "data/merged/mnq_dxfeed_1s_2024_2025.parquet"
OUT_FILE     = "data/merged/mnq_1s_2021_2025.parquet"

def memory_safe_merge():
    print("Initializing memory-safe merge pipeline...")
    
    v_files = sorted(glob.glob(VENDOR_FILES))
    if not v_files:
        raise FileNotFoundError("No vendor files found.")
        
    sample = pd.read_parquet(v_files[0])
    
    correct_columns = ["ts_utc", "Open", "High", "Low", "Close", "Volume"]
    
    if not all(col in sample.columns for col in correct_columns):
        raise ValueError(f"First file missing columns! Found: {sample.columns}")
        
    sample = sample[correct_columns]
    schema = pa.Table.from_pandas(sample).schema

    with pq.ParquetWriter(OUT_FILE, schema, compression='snappy') as writer:
        
        def process_and_write(file_path, label):
            print(f"  > Processing {label}: {os.path.basename(file_path)}")
            df = pd.read_parquet(file_path)
            
            df = df[correct_columns]
            
            if df["ts_utc"].dt.tz is None:
                df["ts_utc"] = pd.to_datetime(df["ts_utc"], utc=True)
            else:
                df["ts_utc"] = df["ts_utc"].dt.tz_convert("UTC")
            
            df = df.sort_values("ts_utc")
            
            table = pa.Table.from_pandas(df, schema=schema)
            writer.write_table(table)
            
            del df
            del table

        print("\n--- Phase 1: Streaming Vendor Data (2021-2023) ---")
        for f in v_files:
            process_and_write(f, "Vendor")

        print("\n--- Phase 2: Streaming Client Data (2024-2025) ---")
        if not os.path.exists(DXFEED_FILE):
             raise FileNotFoundError(f"Missing dxFeed file: {DXFEED_FILE}")
        
        process_and_write(DXFEED_FILE, "Client")

    print("-" * 40)
    print(f"✅ FINAL SUCCESS! Master Dataset saved to {OUT_FILE}")
    print("-" * 40)

if __name__ == "__main__":
    memory_safe_merge()