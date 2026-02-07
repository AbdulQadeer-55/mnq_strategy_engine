import glob
import pandas as pd

files = sorted(glob.glob("data/standardized/dxfeed/*.parquet"))
assert files, "No parquet files found."

for f in files:
    print("\nFile:", f)
    df = pd.read_parquet(f, columns=["ts_utc","Open","High","Low","Close","Volume"])

    print("Rows:", len(df))
    print("Start:", df["ts_utc"].iloc[0])
    print("End:  ", df["ts_utc"].iloc[-1])

    # duplicates
    dup = df["ts_utc"].duplicated().sum()
    print("Duplicate timestamps:", dup)

    # monotonic
    is_sorted = df["ts_utc"].is_monotonic_increasing
    print("Monotonic increasing:", is_sorted)

    # missing/NaT
    nat = df["ts_utc"].isna().sum()
    print("NaT timestamps:", nat)

    # OHLC sanity
    bad_high = (df["High"] < df[["Open","Close"]].max(axis=1)).sum()
    bad_low  = (df["Low"]  > df[["Open","Close"]].min(axis=1)).sum()
    print("Bad High rows:", bad_high)
    print("Bad Low rows: ", bad_low)

    # volume sanity
    neg_vol = (df["Volume"] < 0).sum()
    print("Negative volume rows:", neg_vol)
