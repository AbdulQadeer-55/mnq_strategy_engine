#!/usr/bin/env python3
import glob
import os
from typing import Optional, Tuple, List
import pandas as pd


# Common timestamp column names seen in market data exports
CANDIDATE_TIME_COLS = [
    "Time", "time", "Timestamp", "timestamp",
    "Datetime", "datetime", "DateTime", "DATE_TIME",
    "Date", "date",
]

# If date+time are split across columns, we try these pairings (in order)
CANDIDATE_DATE_TIME_PAIRS = [
    ("Date", "Time"),
    ("date", "time"),
    ("DATE", "TIME"),
    ("TradingDate", "Time"),
    ("Day", "Time"),
]


def sniff_sep(path: str) -> str:
    """Try common separators and return the best match."""
    for sep in [",", ";", "\t", "|"]:
        try:
            df = pd.read_csv(path, sep=sep, nrows=5)
            # dxFeed and most OHLCV files will have multiple columns
            if df.shape[1] >= 5:
                return sep
        except Exception:
            pass
    return ","


def _try_parse_datetime_series(s: pd.Series) -> Optional[pd.Series]:
    """Try to parse a datetime series robustly; return parsed series or None."""
    try:
        parsed = pd.to_datetime(s, errors="coerce", utc=False)
        # If too many NaT, treat as failure
        if parsed.notna().mean() < 0.80:
            return None
        return parsed
    except Exception:
        return None


def find_time_column(df: pd.DataFrame) -> Optional[str]:
    """
    Identify the timestamp column.
    IMPORTANT: We only auto-parse *string/object* columns to avoid
    selecting numeric columns like Close/Open which pandas interprets as epoch.
    """
    cols = list(df.columns)

    # 1) Exact name match first
    for c in cols:
        if c.strip() in CANDIDATE_TIME_COLS:
            # Validate it's parseable
            parsed = _try_parse_datetime_series(df[c].astype(str))
            if parsed is not None:
                return c

    # 2) Try split Date + Time columns
    for dcol, tcol in CANDIDATE_DATE_TIME_PAIRS:
        if dcol in cols and tcol in cols:
            combined = (df[dcol].astype(str).str.strip() + " " + df[tcol].astype(str).str.strip())
            parsed = _try_parse_datetime_series(combined)
            if parsed is not None:
                return f"{dcol}+{tcol}"

    # 3) Fallback: scan ONLY object/string-like columns
    obj_cols = [c for c in cols if df[c].dtype == "object"]
    for c in obj_cols:
        parsed = _try_parse_datetime_series(df[c].astype(str))
        if parsed is not None:
            return c

    return None


def extract_start_end(
    file_path: str,
    sep: str,
    time_col_spec: str,
) -> Tuple[pd.Timestamp, pd.Timestamp]:
    """
    Extract start and end timestamps using head+tail reads.
    time_col_spec can be "Time" or "Date+Time" indicator like "Date+Time".
    """
    # Read small head chunk
    head = pd.read_csv(file_path, sep=sep, nrows=500)

    # Determine how to build datetime series
    def get_dt(df: pd.DataFrame) -> pd.Series:
        if "+" in time_col_spec:
            dcol, tcol = time_col_spec.split("+", 1)
            combined = (df[dcol].astype(str).str.strip() + " " + df[tcol].astype(str).str.strip())
            parsed = pd.to_datetime(combined, errors="coerce", utc=False)
            return parsed
        else:
            parsed = pd.to_datetime(df[time_col_spec].astype(str), errors="coerce", utc=False)
            return parsed

    head_dt = get_dt(head).dropna()
    if head_dt.empty:
        raise ValueError("Could not parse datetime from head rows.")

    # Read tail efficiently with chunks, keep only last chunk
    last_chunk = None
    for chunk in pd.read_csv(file_path, sep=sep, chunksize=200000):
        last_chunk = chunk
    if last_chunk is None:
        raise ValueError("File appears empty or unreadable.")
    tail_dt = get_dt(last_chunk).dropna()
    if tail_dt.empty:
        raise ValueError("Could not parse datetime from tail rows.")

    return head_dt.iloc[0], tail_dt.iloc[-1]


def main() -> None:
    files = sorted(glob.glob("data/raw_client/*.csv"))
    print(f"Found {len(files)} files in data/raw_client/*.csv\n")

    if not files:
        print("No files found. Put client CSVs into data/raw_client/ and re-run.")
        return

    inventory = []

    for f in files:
        base = os.path.basename(f)
        size_mb = os.path.getsize(f) / 1024 / 1024
        print(f"Checking: {base}")
        print(f"  > Size: {size_mb:.2f} MB")

        sep = sniff_sep(f)
        print(f"  > Detected sep: {repr(sep)}")

        # Read some rows to inspect columns/types
        df_preview = pd.read_csv(f, sep=sep, nrows=50)
        cols = list(df_preview.columns)
        print(f"  > Columns ({len(cols)}): {cols}")

        time_col_spec = find_time_column(df_preview)
        if time_col_spec is None:
            print("  > ERROR: Could not identify a datetime column automatically.")
            print("  > ACTION: Paste the header row here so we can map the correct time column.")
            print("-" * 80)
            continue

        print(f"  > Detected time column: {time_col_spec}")

        # Start/end
        try:
            t0, t1 = extract_start_end(f, sep, time_col_spec)
            print(f"  > Start Date: {t0}")
            print(f"  > End Date:   {t1}")
        except Exception as e:
            print(f"  > ERROR extracting start/end: {e}")
            print("  > ACTION: We need to inspect raw rows for timestamp formatting issues.")
            print("-" * 80)
            continue

        # Print a tiny sample of the datetime + OHLC-like columns for sanity
        sample_cols = cols[:]
        # show at most 8 columns in the sample printout
        sample_cols = sample_cols[:8]
        print("  > Sample rows (first 2):")
        print(df_preview[sample_cols].head(2).to_string(index=False))

        print("-" * 80)

        inventory.append({
            "file": base,
            "size_mb": size_mb,
            "sep": sep,
            "time_col": time_col_spec,
            "start": str(t0),
            "end": str(t1),
            "columns": cols,
        })

    # Summary: what you have + what you still need
    if inventory:
        print("\n==================== INVENTORY SUMMARY ====================")
        for item in inventory:
            print(f"- {item['file']}")
            print(f"  size={item['size_mb']:.2f}MB sep={repr(item['sep'])} time_col={item['time_col']}")
            print(f"  start={item['start']}  end={item['end']}")
        print("===========================================================\n")

        print("NEXT INFO NEEDED TO PROCEED (Checklist):")
        print("1) Confirm timestamp timezone:")
        print("   - Are timestamps in UTC or exchange/local time?")
        print("   - Your strategy OR window is defined in UTC (14:30–14:46 UTC).")
        print("2) Confirm schema mapping:")
        print("   - Identify which columns are Open/High/Low/Close/Volume (names differ by export).")
        print("3) Define final backtest window:")
        print("   - Example: 2021-01-01 to 2025-12-31 (5 years).")
        print("4) Missing data ranges to download:")
        print("   - Anything before the earliest client start date up to 2023-12-13 (based on your earlier logs).")
        print("5) Decide merge rules:")
        print("   - If vendor data overlaps dxFeed, which source wins?")
        print("   - Standardize to one timezone (recommend UTC) and one bar definition (1-second OHLC).")


if __name__ == "__main__":
    main()
