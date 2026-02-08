import pandas as pd
import pyarrow.parquet as pq
import os
import itertools
from datetime import time
import time as t_module

DATA_FILE = "data/merged/mnq_1s_2021_2025.parquet"
NEWS_FILE = "data/news_blackout.csv"

TP_RANGE = range(20, 105, 10)
SL_RANGE = range(20, 105, 10)
FIB_LEVELS = [0.382, 0.50, 0.618]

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

def run_day_multi_param(day_df, param_combinations):
    or_slice = day_df[(day_df["time"] >= OR_START) & (day_df["time"] < OR_END)]
    if or_slice.empty: return []

    or_high = or_slice["High"].max()
    or_low  = or_slice["Low"].min()
    or_range = or_high - or_low

    session_df = day_df[(day_df["time"] >= OR_END) & (day_df["time"] <= EOD_TIME)]
    if session_df.empty: return []

    highs = session_df["High"].values
    lows  = session_df["Low"].values
    closes = session_df["Close"].values
    
    day_results = []
    
    for params in param_combinations:
        tp = params['tp']
        sl = params['sl']
        fib = params['fib']
        
        bias = None
        position = 0
        entry_price = 0.0
        tp_price = 0.0
        sl_price = 0.0
        
        trade_pnl = 0.0
        trade_status = "No Trade"
        
        for i in range(len(highs)):
            curr_h = highs[i]
            curr_l = lows[i]
            
            if position == 0:
                if bias is None:
                    if curr_h > or_high:
                        bias = "Long"
                        entry_price = or_high - (or_range * fib)
                    elif curr_l < or_low:
                        bias = "Short"
                        entry_price = or_low + (or_range * fib)
                else:
                    if bias == "Long" and curr_l < or_low:
                        bias = "Short"
                        entry_price = or_low + (or_range * fib)
                    elif bias == "Short" and curr_h > or_high:
                        bias = "Long"
                        entry_price = or_high - (or_range * fib)
                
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
                        trade_pnl = tp; trade_status = "Win"; break
                    if curr_l <= sl_price:
                        trade_pnl = -sl; trade_status = "Loss"; break
                elif position == -1:
                    if curr_l <= tp_price:
                        trade_pnl = tp; trade_status = "Win"; break
                    if curr_h >= sl_price:
                        trade_pnl = -sl; trade_status = "Loss"; break
        
        if position != 0 and trade_status == "No Trade":
            exit_price = closes[-1]
            trade_pnl = (exit_price - entry_price) if position == 1 else (entry_price - exit_price)
            trade_status = "EOD"
            
        if position != 0:
            day_results.append({
                'tp': tp, 'sl': sl, 'fib': fib,
                'pnl': trade_pnl, 'status': trade_status
            })
            
    return day_results

def run_optimization():
    print(f"Starting Optimization on {DATA_FILE}...")
    start_time = t_module.time()
    
    combos = list(itertools.product(TP_RANGE, SL_RANGE, FIB_LEVELS))
    param_list = [{'tp': c[0], 'sl': c[1], 'fib': c[2]} for c in combos]
    print(f"Testing {len(param_list)} parameter combinations per day...")
    
    blackout_dates = get_news_dates()
    parquet_file = pq.ParquetFile(DATA_FILE)
    
    agg_stats = { (p['tp'], p['sl'], p['fib']): {'pnl': 0.0, 'wins': 0, 'trades': 0} for p in param_list }
    
    buffer_df = pd.DataFrame()
    total_chunks = parquet_file.num_row_groups
    
    for i in range(total_chunks):
        chunk = parquet_file.read_row_group(i).to_pandas()
        
        if buffer_df.empty: buffer_df = chunk
        else: buffer_df = pd.concat([buffer_df, chunk])
        
        buffer_df["ts_utc"] = pd.to_datetime(buffer_df["ts_utc"], utc=True)
        buffer_df["date_str"] = buffer_df["ts_utc"].dt.date.astype(str)
        buffer_df["time"] = buffer_df["ts_utc"].dt.time
        
        unique_days = buffer_df["date_str"].unique()
        days_to_process = unique_days[:-1] if i < total_chunks - 1 else unique_days
        
        for d in days_to_process:
            if d in blackout_dates: continue
            
            day_data = buffer_df[buffer_df["date_str"] == d]
            
            results = run_day_multi_param(day_data, param_list)
            
            for res in results:
                key = (res['tp'], res['sl'], res['fib'])
                agg_stats[key]['pnl'] += res['pnl']
                agg_stats[key]['trades'] += 1
                if res['status'] == "Win":
                    agg_stats[key]['wins'] += 1

        if i < total_chunks - 1:
            last_day = unique_days[-1]
            buffer_df = buffer_df[buffer_df["date_str"] == last_day]
        else:
            buffer_df = pd.DataFrame()
            
        print(f"  > Chunk {i+1}/{total_chunks} processed.")

    print("\noptimization complete. Sorting results...")
    
    final_data = []
    for key, stats in agg_stats.items():
        tp, sl, fib = key
        win_rate = (stats['wins'] / stats['trades'] * 100) if stats['trades'] > 0 else 0
        final_data.append({
            'Fib': fib, 'TP': tp, 'SL': sl,
            'Total PnL': stats['pnl'],
            'Trades': stats['trades'],
            'Win Rate': win_rate
        })
    
    df_res = pd.DataFrame(final_data)
    df_res = df_res.sort_values("Total PnL", ascending=False)
    
    out_file = "data/optimization_results_top50.csv"
    df_res.head(50).to_csv(out_file, index=False)
    
    print("\n--- TOP 5 PARAMETER SETS ---")
    print(df_res.head(5).to_string(index=False))
    print(f"\nFull results saved to {out_file}")
    print(f"Total Time: {(t_module.time() - start_time)/60:.1f} minutes")

if __name__ == "__main__":
    run_optimization()