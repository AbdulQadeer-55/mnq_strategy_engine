import pandas as pd
import glob
import os
import pyarrow as pa
import pyarrow.parquet as pq

# --- CONFIGURATION ---
VENDOR_FILES = "data/standardized/vendor/*.parquet"
DXFEED_FILE  = "data/merged/mnq_dxfeed_1s_2024_2025.parquet"
OUT_FILE     = "data/merged/mnq_1s_2021_2025.parquet"
# ---------------------

def memory_safe_merge():
    print("Initializing memory-safe merge pipeline...")
    
    # 1. Get Schema from the first file
    v_files = sorted(glob.glob(VENDOR_FILES))
    if not v_files:
        raise FileNotFoundError("No vendor files found.")
        
    # Read just the schema from the first file
    sample = pd.read_parquet(v_files[0])
    
    # Define the STRICT column order we want for the final file
    # (Using standard OHLVC order is best practice)
    correct_columns = ["ts_utc", "Open", "High", "Low", "Close", "Volume"]
    
    # Verify sample has all needed columns
    if not all(col in sample.columns for col in correct_columns):
        raise ValueError(f"First file missing columns! Found: {sample.columns}")
        
    # Create PyArrow schema based on this correct order
    # We force the sample df to this order first to generate the schema object
    sample = sample[correct_columns]
    schema = pa.Table.from_pandas(sample).schema

    # 2. Open the Writer
    with pq.ParquetWriter(OUT_FILE, schema, compression='snappy') as writer:
        
        # --- Helper Function to Write ---
        def process_and_write(file_path, label):
            print(f"  > Processing {label}: {os.path.basename(file_path)}")
            df = pd.read_parquet(file_path)
            
            # FORCE COLUMN ORDER TO MATCH SCHEMA
            # This fixes the "ValueError: Table schema does not match"
            df = df[correct_columns]
            
            # Ensure UTC & Sort
            if df["ts_utc"].dt.tz is None:
                df["ts_utc"] = pd.to_datetime(df["ts_utc"], utc=True)
            else:
                df["ts_utc"] = df["ts_utc"].dt.tz_convert("UTC")
            
            df = df.sort_values("ts_utc")
            
            # Convert to Table and Write
            table = pa.Table.from_pandas(df, schema=schema)
            writer.write_table(table)
            
            # Clean up RAM
            del df
            del table

        # --- Phase 1: Vendor Data ---
        print("\n--- Phase 1: Streaming Vendor Data (2021-2023) ---")
        for f in v_files:
            process_and_write(f, "Vendor")

        # --- Phase 2: Client Data ---
        print("\n--- Phase 2: Streaming Client Data (2024-2025) ---")
        if not os.path.exists(DXFEED_FILE):
             raise FileNotFoundError(f"Missing dxFeed file: {DXFEED_FILE}")
        
        # We need to handle the Client file carefully if it overlaps or is unsorted
        # But for memory safety, we load, reorder, and write.
        process_and_write(DXFEED_FILE, "Client")

    print("-" * 40)
    print(f"✅ FINAL SUCCESS! Master Dataset saved to {OUT_FILE}")
    print("-" * 40)

if __name__ == "__main__":
    memory_safe_merge()