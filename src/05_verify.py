"""Independent verification of the Spark result 'price_buckets' with pandas, straight from the raw CSV.

Usage: python src/05_verify.py [raw_csv] [gold_parquet_dir]
On Onyxia, first copy the gold table locally:
  mc cp --recursive s3/$LAB_BUCKET_NAME/wine/processed/gold/price_buckets/ data/processed/gold/price_buckets/
"""
import sys
import pandas as pd

raw = sys.argv[1] if len(sys.argv) > 1 else "data/raw/vivinoallwineexportfrance/vivinoAllWineExportFrance.csv"
gold = sys.argv[2] if len(sys.argv) > 2 else "data/processed/gold/price_buckets"

df = pd.read_csv(raw, encoding="utf-8-sig")
df = df[df["Name_domain"].fillna("").str.strip() != ""]
df = df[(df["Average_rating"] > 0) & (df["Price"] > 0)].drop_duplicates()

edges = [0, 10, 20, 50, 100, 300, float("inf")]
labels = ["a. <10", "b. 10-20", "c. 20-50", "d. 50-100", "e. 100-300", "f. 300+"]
df["price_bucket_eur"] = pd.cut(df["Price"], bins=edges, labels=labels, right=False)
mine = df.groupby("price_bucket_eur", observed=True).agg(
    n_wines=("Price", "size"), avg_rating=("Average_rating", "mean")).reset_index()

spark = pd.read_parquet(gold)[["price_bucket_eur", "n_wines", "avg_rating"]]
both = mine.merge(spark, on="price_bucket_eur", suffixes=("_pandas", "_spark"))
both["ok"] = (both["n_wines_pandas"] == both["n_wines_spark"]) & \
             ((both["avg_rating_pandas"] - both["avg_rating_spark"]).abs() < 0.001)
print(both.round(3).to_string(index=False))

assert len(both) == len(labels), "missing price buckets"
assert both["ok"].all(), "MISMATCH between pandas and Spark"
print("VERIFIED: pandas (raw CSV) and Spark (gold) give the same result")
