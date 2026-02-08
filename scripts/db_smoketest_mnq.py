import os
import databento as db

API_KEY = os.environ["DATABENTO_API_KEY"]
client = db.Historical(API_KEY)

dataset = "GLBX.MDP3"
schema = "ohlcv-1s"
symbol = "MNQ.v.0"

store = client.timeseries.get_range(
    dataset=dataset,
    schema=schema,
    symbols=[symbol],
    stype_in="continuous",        # <--- this line is required
    start="2022-01-03T00:00:00",
    end="2022-01-04T00:00:00",
)

out_dir = "data/raw_vendor/databento"
os.makedirs(out_dir, exist_ok=True)
out_path = f"{out_dir}/mnq_smoke_ohlcv1s_2022-01-03_{symbol}.dbn"
store.to_file(out_path)

print("Saved:", out_path)
print("If this file has size >0, continuous symbology is working.")
