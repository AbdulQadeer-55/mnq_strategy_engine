import databento as db

path = "data/raw_databento/glbx-mdp3-20210101-20231231.ohlcv-1s.dbn"

store = db.DBNStore.from_file(path)

df = store.to_df()
print(df.head())
print("Rows:", len(df))
print(df.columns)
