import pandas as pd
import pyarrow.parquet as pq
import matplotlib.pyplot as plt
import os
from datetime import time

# --- CONFIGURATION ---
DATA_FILE = "data/merged/mnq_1s_2021_2025.parquet"
NEWS_FILE = "data/news_blackout.csv"
OUT_DIR   = "deliverables"

# --- WINNING PARAMETERS ---
BEST_TP = 100
BEST_SL = 100
BEST_FIB = 0.618

# Strategy Constants
OR_START = time(14, 30)
OR_END   = time(14, 46)
EOD_TIME = time(20, 49)

def get_news_dates():
    if os.path.exists(NEWS_FILE):
        try:
            df = pd.read_csv(NEWS_FILE)
            return set(df.iloc[:, 0].astype(str).tolist())
        except:
            return set()
    return set()

def process_day_detailed(day_df, tp, sl, fib):
    """
    Runs logic for a single day and returns detailed trade rows.
    """
    # 1. OR Logic
    or_slice = day_df[(day_df["time"] >= OR_START) & (day_df["time"] < OR_END)]
    if or_slice.empty: return []
    
    or_high = or_slice["High"].max()
    or_low  = or_slice["Low"].min()
    or_range = or_high - or_low
    
    # 2. Session Logic
    session = day_df[(day_df["time"] >= OR_END) & (day_df["time"] <= EOD_TIME)]
    if session.empty: return []
    
    # Numpy arrays for speed
    highs = session["High"].values
    lows  = session["Low"].values
    closes = session["Close"].values
    times = session["ts_utc"].values
    
    bias = None
    position = 0
    entry_price = 0.0
    tp_price = 0.0
    sl_price = 0.0
    
    entry_time = None
    trades = []
    
    for i in range(len(highs)):
        curr_h = highs[i]
        curr_l = lows[i]
        curr_t = times[i]
        
        if position == 0:
            # Bias Setup
            if bias is None:
                if curr_h > or_high: bias = "Long"; entry_price = or_high - (or_range * fib)
                elif curr_l < or_low: bias = "Short"; entry_price = or_low + (or_range * fib)
            else:
                if bias == "Long" and curr_l < or_low: bias = "Short"; entry_price = or_low + (or_range * fib)
                elif bias == "Short" and curr_h > or_high: bias = "Long"; entry_price = or_high - (or_range * fib)
            
            # Entry Trigger
            if bias == "Long" and curr_l <= entry_price:
                position = 1
                tp_price = entry_price + tp
                sl_price = entry_price - sl
                entry_time = curr_t
            elif bias == "Short" and curr_h >= entry_price:
                position = -1
                tp_price = entry_price - tp
                sl_price = entry_price + sl
                entry_time = curr_t
        else:
            # Trade Management
            result = None
            pnl = 0.0
            
            if position == 1:
                if curr_h >= tp_price: result = "Win"; pnl = tp
                elif curr_l <= sl_price: result = "Loss"; pnl = -sl
            elif position == -1:
                if curr_l <= tp_price: result = "Win"; pnl = tp
                elif curr_h >= sl_price: result = "Loss"; pnl = -sl
            
            if result:
                trades.append({
                    "Date": str(pd.Timestamp(curr_t).date()), 
                    "Entry Time": entry_time, "Exit Time": curr_t,
                    "Type": "Long" if position == 1 else "Short",
                    "Entry Price": entry_price, "Exit Price": tp_price if result == "Win" else sl_price,
                    "Result": result, "PnL": pnl
                })
                break # One trade per day
    
    # EOD Exit
    if position != 0 and not trades:
        pnl = (closes[-1] - entry_price) if position == 1 else (entry_price - closes[-1])
        trades.append({
            "Date": str(pd.Timestamp(times[-1]).date()), 
            "Entry Time": entry_time, "Exit Time": times[-1],
            "Type": "Long" if position == 1 else "Short",
            "Entry Price": entry_price, "Exit Price": closes[-1],
            "Result": "EOD", "PnL": pnl
        })

    return trades

def generate_report_stream():
    os.makedirs(OUT_DIR, exist_ok=True)
    print(f"Streaming data for Final Report (TP={BEST_TP}, SL={BEST_SL}, Fib={BEST_FIB})...")
    
    blackout_dates = get_news_dates()
    parquet_file = pq.ParquetFile(DATA_FILE)
    
    all_trades = []
    buffer_df = pd.DataFrame()
    
    total_chunks = parquet_file.num_row_groups
    
    for i in range(total_chunks):
        chunk = parquet_file.read_row_group(i).to_pandas()
        
        if buffer_df.empty: buffer_df = chunk
        else: buffer_df = pd.concat([buffer_df, chunk])
        
        # Pre-process chunk
        buffer_df["ts_utc"] = pd.to_datetime(buffer_df["ts_utc"], utc=True)
        buffer_df["date_str"] = buffer_df["ts_utc"].dt.date.astype(str)
        buffer_df["time"] = buffer_df["ts_utc"].dt.time
        
        unique_days = buffer_df["date_str"].unique()
        
        # Process all complete days (skip the last one in buffer)
        days_to_process = unique_days[:-1] if i < total_chunks - 1 else unique_days
        
        for d in days_to_process:
            if d in blackout_dates: continue
            
            day_df = buffer_df[buffer_df["date_str"] == d]
            day_trades = process_day_detailed(day_df, BEST_TP, BEST_SL, BEST_FIB)
            all_trades.extend(day_trades)
        
        # Manage buffer
        if i < total_chunks - 1:
            last_day = unique_days[-1]
            buffer_df = buffer_df[buffer_df["date_str"] == last_day]
        else:
            buffer_df = pd.DataFrame()
            
        print(f"  > Chunk {i+1}/{total_chunks} processed. Total trades so far: {len(all_trades)}")

    # --- GENERATE OUTPUTS ---
    print("\nGenerating Charts and Excel...")
    trades_df = pd.DataFrame(all_trades)
    
    if trades_df.empty:
        print("No trades found! Check your data or parameters.")
        return

    # 1. Equity Curve
    trades_df["Cumulative PnL"] = trades_df["PnL"].cumsum()
    
    plt.figure(figsize=(12, 6))
    plt.plot(pd.to_datetime(trades_df["Date"]), trades_df["Cumulative PnL"])
    plt.title(f"Cumulative PnL (Points) - Fib {BEST_FIB} TP {BEST_TP} SL {BEST_SL}")
    plt.xlabel("Date")
    plt.ylabel("Points")
    plt.grid(True)
    plt.savefig(f"{OUT_DIR}/equity_curve.png")
    print("Saved Equity Curve chart.")

    # 2. Monthly Stats
    trades_df["Date_Dt"] = pd.to_datetime(trades_df["Date"])
    trades_df["Month"] = trades_df["Date_Dt"].dt.to_period("M")
    monthly = trades_df.groupby("Month")["PnL"].sum().reset_index()
    monthly["Month"] = monthly["Month"].astype(str)

    # 3. Save Excel
    excel_path = f"{OUT_DIR}/Final_Strategy_Report_MNQ.xlsx"
    with pd.ExcelWriter(excel_path) as writer:
        trades_df.drop(columns=["Date_Dt", "Month"]).to_excel(writer, sheet_name="Trade Log", index=False)
        monthly.to_excel(writer, sheet_name="Monthly PnL", index=False)
    
    print(f"Saved detailed Excel report: {excel_path}")
    
    # 4. Console Summary
    print("\n--- FINAL STRATEGY METRICS ---")
    print(f"Total Net PnL: {trades_df['PnL'].sum():.2f}")
    win_r = len(trades_df[trades_df['Result']=='Win']) / len(trades_df) * 100
    print(f"Win Rate:      {win_r:.2f}%")
    print(f"Total Trades:  {len(trades_df)}")

if __name__ == "__main__":
    generate_report_stream()