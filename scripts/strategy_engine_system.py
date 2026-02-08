import pandas as pd
import pyarrow.parquet as pq
import os
from datetime import time

DATA_FILE = "data/merged/mnq_1s_2021_2025.parquet"
NEWS_FILE = "data/news_blackout.csv"

OR_START = time(14, 30)
OR_END   = time(14, 46)
EOD_TIME = time(20, 49)
TP_POINTS = 40
SL_POINTS = 40
FIB_LEVEL = 0.50

def get_news_dates():
    if os.path.exists(NEWS_FILE):
        try:
            df = pd.read_csv(NEWS_FILE)
            return set(df.iloc[:, 0].astype(str).tolist())
        except:
            return set()
    return set()

def run_day_logic(day_df, tp, sl, fib_ratio):
    or_slice = day_df[(day_df["time"] >= OR_START) & (day_df["time"] < OR_END)]
    
    if or_slice.empty:
        return 0.0, "No Data", 0

    or_high = or_slice["High"].max()
    or_low  = or_slice["Low"].min()
    or_range = or_high - or_low

    session_df = day_df[(day_df["time"] >= OR_END) & (day_df["time"] <= EOD_TIME)]
    
    if session_df.empty:
        return 0.0, "No Session", 0

    times = session_df["time"].values
    highs = session_df["High"].values
    lows  = session_df["Low"].values
    closes = session_df["Close"].values
    
    bias = None
    position = 0
    entry_price = 0.0
    tp_price = 0.0
    sl_price = 0.0
    
    for i in range(len(highs)):
        curr_h = highs[i]
        curr_l = lows[i]
        
        if position == 0:
            if bias is None:
                if curr_h > or_high:
                    bias = "Long"
                    entry_price = or_high - (or_range * fib_ratio)
                elif curr_l < or_low:
                    bias = "Short"
                    entry_price = or_low + (or_range * fib_ratio)
            else:
                if bias == "Long" and curr_l < or_low:
                    bias = "Short"
                    entry_price = or_low + (or_range * fib_ratio)
                elif bias == "Short" and curr_h > or_high:
                    bias = "Long"
                    entry_price = or_high - (or_range * fib_ratio)

            if bias == "Long" and curr_l <= entry_price:
                position = 1
                tp_price = entry_price + tp
                sl_price = entry_price - sl
            elif bias == "Short" and curr_h >= entry_price:
                position = -1
                tp_price = entry_price - tp
                sl_price = entry_price + sl
                
        else:
            if position == 1:
                if curr_h >= tp_price:
                    return tp, "Win", 1
                if curr_l <= sl_price:
                    return -sl, "Loss", 1
            elif position == -1:
                if curr_l <= tp_price:
                    return tp, "Win", 1
                if curr_h >= sl_price:
                    return -sl, "Loss", 1

    if position != 0:
        exit_price = closes[-1]
        pnl = (exit_price - entry_price) if position == 1 else (entry_price - exit_price)
        return pnl, "EOD", 1

    return 0.0, "No Trade", 0

def stream_backtest():
    print(f"Starting low-memory backtest on {DATA_FILE}...")
    
    blackout_dates = get_news_dates()
    parquet_file = pq.ParquetFile(DATA_FILE)
    
    results = []
    
    buffer_df = pd.DataFrame()
    
    total_chunks = parquet_file.num_row_groups
    print(f"Processing {total_chunks} file chunks...")

    for i in range(total_chunks):
        chunk = parquet_file.read_row_group(i).to_pandas()
        
        if buffer_df.empty:
            buffer_df = chunk
        else:
            buffer_df = pd.concat([buffer_df, chunk])
        
        buffer_df["ts_utc"] = pd.to_datetime(buffer_df["ts_utc"], utc=True)
        buffer_df["date_str"] = buffer_df["ts_utc"].dt.date.astype(str)
        buffer_df["time"] = buffer_df["ts_utc"].dt.time
        
        unique_days = buffer_df["date_str"].unique()
        
        if i < total_chunks - 1:
            days_to_process = unique_days[:-1]
        else:
            days_to_process = unique_days
            
        for d in days_to_process:
            if d in blackout_dates:
                continue
                
            day_data = buffer_df[buffer_df["date_str"] == d]
            
            pnl, status, trades = run_day_logic(day_data, TP_POINTS, SL_POINTS, FIB_LEVEL)
            
            results.append({
                "Date": d,
                "PnL": pnl,
                "Status": status
            })
        
        if i < total_chunks - 1:
            last_day = unique_days[-1]
            buffer_df = buffer_df[buffer_df["date_str"] == last_day]
        else:
            buffer_df = pd.DataFrame()
            
        print(f"  > Chunk {i+1}/{total_chunks} processed. Total Trades found: {len([r for r in results if r['Status']!='No Trade'])}")

    res_df = pd.DataFrame(results)
    
    wins = len(res_df[res_df["Status"] == "Win"])
    losses = len(res_df[res_df["Status"] == "Loss"])
    total_trades = wins + losses + len(res_df[res_df["Status"] == "EOD"])
    
    print("\n" + "="*40)
    print("BACKTEST COMPLETE (2021-2025)")
    print("="*40)
    print(f"Total PnL (Points): {res_df['PnL'].sum():.2f}")
    print(f"Total Trades:       {total_trades}")
    if total_trades > 0:
        print(f"Win Rate:           {(wins/total_trades)*100:.2f}%")
    
    res_df.to_csv("data/backtest_results_stream.csv", index=False)
    print("\nSaved detailed log to data/backtest_results_stream.csv")

if __name__ == "__main__":
    stream_backtest()