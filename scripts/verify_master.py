import pandas as pd
import os

FILE = "data/merged/mnq_1s_2021_2025.parquet"

print(f"Verifying {FILE}...")
if not os.path.exists(FILE):
    raise FileNotFoundError("Master file not found!")

# Read the file (Pandas reads Parquet very fast)
df = pd.read_parquet(FILE)

print(f"\n--- DATASET STATS ---")
print(f"Total Rows: {len(df):,}")
print(f"Start Date: {df['ts_utc'].iloc[0]}")
print(f"End Date:   {df['ts_utc'].iloc[-1]}")
print(f"Columns:    {list(df.columns)}")

print(f"\n--- INTEGRITY CHECKS ---")
# 1. Check for sorting
is_sorted = df["ts_utc"].is_monotonic_increasing
print(f"Is Sorted:            {is_sorted} (Must be True)")

# 2. Check for duplicates
dupes = df["ts_utc"].duplicated().sum()
print(f"Duplicate timestamps: {dupes} (Should be 0)")

# 3. Check the critical SEAM (Dec 2023 -> Jan 2024)
# We inspect the transition from Vendor data to Client data
seam_check = df[(df["ts_utc"] >= "2023-12-29 20:00") & (df["ts_utc"] <= "2024-01-02 06:00")]

if not seam_check.empty:
    print(f"\n--- SEAM INSPECTION (Vendor -> Client) ---")
    print("Showing rows around the 2023/2024 New Year transition:")
    # Show last 2 rows of 2023 and first 2 rows of 2024
    print(seam_check.iloc[[0, 1, -2, -1]].to_string())
else:
    print("\n[!] Warning: Could not find data near the 2023-2024 transition.")

print("-" * 40)
if is_sorted and dupes == 0:
    print("✅ DATA IS PERFECT. Ready for Strategy Engine.")
else:
    print("❌ ISSUES FOUND. Do not start strategy yet.")