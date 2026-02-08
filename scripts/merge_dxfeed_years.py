import glob
import os
import pandas as pd

in_files = sorted(glob.glob("data/standardized/dxfeed/*.parquet"))
assert len(in_files) >= 1, "No parquet files found."

out_dir = "data/merged"
os.makedirs(out_dir, exist_ok=True)
out_path = os.path.join(out_dir, "mnq_dxfeed_1s_2024_2025.parquet")

dfs = [pd.read_parquet(f) for f in in_files]
df = pd.concat(dfs, ignore_index=True)

df = df.sort_values("ts_utc").drop_duplicates(subset=["ts_utc"], keep="last")

df.to_parquet(out_path, index=False)

print("Saved:", out_path)
print("Rows:", len(df))
print("Start:", df["ts_utc"].iloc[0])
print("End:  ", df["ts_utc"].iloc[-1])
