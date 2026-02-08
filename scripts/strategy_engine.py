import pandas as pd
import numpy as np
import os
from datetime import datetime, time

# --- CONFIGURATION ---
DATA_FILE = "data/merged/mnq_1s_2021_2025.parquet"
NEWS_FILE = "data/news_blackout.csv"

# Strategy Defaults (Will be overridden by Optimizer)
OR_START = time(14, 30)
OR_END   = time(14, 46)
EOD_TIME = time(20, 49)  # Flat all positions
TP_POINTS = 40
SL_POINTS = 40
FIB_LEVEL = 0.50  # 50% Retracement

def load_data():
    print("Loading data...")
    df = pd.read_parquet(DATA_FILE)
    df["date"] = df["ts_utc"].dt.date
    df["time"] = df["ts_utc"].dt.time
    
    # Load News Filter
    if os.path.exists(NEWS_FILE):
        blackout_dates = pd.read_csv(NEWS_FILE)["date"].astype(str).values
        # Filter out news days immediately to save time
        df = df[~df["date"].astype(str).isin(blackout_dates)]
        print(f"Data loaded. Rows after news filter: {len(df):,}")
    else:
        print("No news filter found. Loading full history.")
        
    return df

def run_day_logic(day_df, tp, sl, fib_ratio):
    """
    Simulates the strategy for a SINGLE day.
    Returns: PnL (in points), Result (Win/Loss/None), Trade Count
    """
    # 1. Define Opening Range (OR)
    or_slice = day_df[(day_df["time"] >= OR_START) & (day_df["time"] < OR_END)]
    
    if or_slice.empty:
        return 0.0, "No Data", 0

    or_high = or_slice["High"].max()
    or_low  = or_slice["Low"].min()
    or_range = or_high - or_low

    # 2. Trading Session (After OR)
    session_df = day_df[(day_df["time"] >= OR_END) & (day_df["time"] <= EOD_TIME)]
    
    if session_df.empty:
        return 0.0, "No Session", 0

    bias = None # 'Long' or 'Short'
    entry_price = None
    position = None # 1 (Long) or -1 (Short)
    
    # Iterate through seconds to find entry
    # Note: iterating rows is slow in Python, but necessary for strict sequential logic
    # We optimize by converting to numpy arrays/tuples
    records = session_df[["ts_utc", "Open", "High", "Low", "Close"]].to_records(index=False)

    for r in records:
        curr_high = r["High"]
        curr_low  = r["Low"]
        
        # --- PHASE A: ESTABLISH BIAS ---
        if bias is None:
            if curr_high > or_high:
                bias = "Long"
                # Calc Entry Level
                # Long Fib = OR High - (Range * Fib)
                entry_price = or_high - (or_range * fib_ratio)
            elif curr_low < or_low:
                bias = "Short"
                # Short Fib = OR Low + (Range * Fib)
                entry_price = or_low + (or_range * fib_ratio)
            continue # Move to next second

        # --- PHASE B: CHECK FOR ENTRY ---
        if position is None:
            # Check if Bias flipped (Client Rule: Bias can switch multiple times)
            # But once we are IN a trade, we ignore bias switches (Client Rule: "Direction Switch... does not force exit")
            
            # Update Bias if price breaks opposite side
            if bias == "Long" and curr_low < or_low:
                bias = "Short"
                entry_price = or_low + (or_range * fib_ratio)
                continue
            elif bias == "Short" and curr_high > or_high:
                bias = "Long"
                entry_price = or_high - (or_range * fib_ratio)
                continue
            
            # Check Entry Trigger (Limit Order logic)
            # Long: Low <= Entry
            if bias == "Long" and curr_low <= entry_price:
                position = 1
                entry_fill = entry_price # Assume perfect fill for limit
                tp_price = entry_fill + tp
                sl_price = entry_fill - sl
            
            # Short: High >= Entry
            elif bias == "Short" and curr_high >= entry_price:
                position = -1
                entry_fill = entry_price
                tp_price = entry_fill - tp
                sl_price = entry_fill + sl
                
            continue # Move to next second (or same second? Client said "check exit first", so next)

        # --- PHASE C: MANAGE TRADE (TP/SL) ---
        if position is not None:
            # Order of Ops: Check TP first, then SL (Client Rule)
            
            # LONG EXIT CHECKS
            if position == 1:
                if curr_high >= tp_price:
                    return tp, "Win", 1
                if curr_low <= sl_price:
                    return -sl, "Loss", 1
            
            # SHORT EXIT CHECKS
            elif position == -1:
                if curr_low <= tp_price:
                    return tp, "Win", 1
                if curr_high >= sl_price:
                    return -sl, "Loss", 1
                    
    # End of Day (Flat)
    if position is not None:
        close_price = records[-1]["Close"]
        pnl = (close_price - entry_fill) * position
        return pnl, "EOD", 1

    return 0.0, "No Trade", 0

def run_backtest():
    df = load_data()
    
    # Group by date
    days = df["date"].unique()
    print(f"Running backtest on {len(days)} days...")
    
    results = []
    
    # Loop days (Using a progress bar would be nice here)
    for d in days:
        day_df = df[df["date"] == d]
        
        # Run Logic
        pnl, status, trades = run_day_logic(day_df, TP_POINTS, SL_POINTS, FIB_LEVEL)
        
        results.append({
            "Date": d,
            "PnL_Points": pnl,
            "Status": status,
            "Trades": trades
        })
        
        if len(results) % 100 == 0:
            print(f"Processed {len(results)} days...")

    # Summary
    res_df = pd.DataFrame(results)
    total_pnl = res_df["PnL_Points"].sum()
    print("\n--- RESULTS ---")
    print(f"Total PnL (Points): {total_pnl:.2f}")
    print(f"Total Trades: {res_df['Trades'].sum()}")
    print(f"Win Rate: {len(res_df[res_df['Status']=='Win']) / len(res_df[res_df['Trades']>0]) * 100:.2f}%")
    
    # Save detailed log
    res_df.to_csv("data/backtest_results_sample.csv", index=False)
    print("Detailed results saved to data/backtest_results_sample.csv")

if __name__ == "__main__":
    run_backtest()