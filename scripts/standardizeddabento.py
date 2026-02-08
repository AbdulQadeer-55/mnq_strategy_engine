import os
import pandas as pd
import databento as db

# 1. Configuration
IN_PATH = "data/raw_databento/glbx-mdp3-20210101-20231231.ohlcv-1s.dbn"
OUT_DIR = "data/standardized/vendor"
os.makedirs(OUT_DIR, exist_ok=True)

print(f"Reading DBN file: {IN_PATH}...")
store = db.DBNStore.from_file(IN_PATH)
df = store.to_df()

# 2. Reset index to move 'ts_event' into columns
df = df.reset_index()

# 3. Rename columns to Canonical Schema
# Your output showed lowercase columns: open, high, low, close, volume
rename_map = {
    "ts_event": "ts_utc",
    "open": "Open",
    "high": "High",
    "low": "Low",
    "close": "Close",
    "volume": "Volume"
}

# 4. Filter and Rename
df = df.rename(columns=rename_map)
df = df[["ts_utc", "Open", "High", "Low", "Close", "Volume"]].copy()

# 5. Clean Timestamp
df["ts_utc"] = pd.to_datetime(df["ts_utc"], utc=True)
df = df.sort_values("ts_utc")

print(f"Total Rows: {len(df)}")
print(f"Date Range: {df['ts_utc'].iloc[0]} to {df['ts_utc'].iloc[-1]}")

# 6. Save as Monthly Parquet Chunks
print("Saving monthly parquet files...")
df["ym"] = df["ts_utc"].dt.strftime("%Y_%m")

for ym, group in df.groupby("ym"):
    out_file = os.path.join(OUT_DIR, f"mnq_vendor_{ym}.parquet")
    # Drop the helper column before saving
    group.drop(columns=["ym"]).to_parquet(out_file, index=False)
    print(f"  > Saved {out_file} ({len(group)} rows)")

print("\n✅ Standardization Complete.")