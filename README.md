# Big Data Project – ECE ING4 · Is expensive wine worth it?

## Authors
- BERTIN Éléonore
- CHARVET Andréa

## Prerequisites
- Onyxia account with S3 storage
- Python 3.11+, Java 17, `pip install -r src/requirements.txt` (tested with PySpark 3.5 locally and 4.1.1 on Onyxia)
- On Onyxia: a service with `mc` and the S3 env vars (`LAB_BUCKET_NAME`, `AWS_*`)
- On Onyxia, the default service limit (2 GiB) is too small for VS Code + Spark: before steps 3-4, run `export PYSPARK_SUBMIT_ARGS="--driver-memory 512m --conf spark.driver.memoryOverhead=256m pyspark-shell"`
- If S3 answers "access key ID does not exist", reload the credentials: Onyxia > Data storage > settings of the "default" profile > "AWS CLI / shared profile", paste it in the terminal

## Dataset
Four public Kaggle datasets, **4.98 MB in total** (downloaded 2026-11-27):

| Name | URL | License | Size |
|---|---|---|---|
| Vivino France – all wines (30,018 wines: price €, rating, region, type) | https://www.kaggle.com/datasets/fredericqiu/vivinoallwineexportfrance | Other – educational use only (see dataset description) | 2.56 MB |
| Consumer vs Critic: Wine-Searcher 2026 (critic score /100 vs Vivino rating /5) | https://www.kaggle.com/datasets/mrbridge/consumer-vs-critic-wine-searcher-2026 | CC BY-SA 4.0 | 0.17 MB (removed from Kaggle after 2026-11-27; our copy is in `src/data_mirror/`) |
| Vivino Wine Data – Top 10 countries (12,205 wines: grape, natural wine) | https://www.kaggle.com/datasets/joshuakalobbowles/vivino-wine-data-top-10-countries-exchina | CC BY 4.0 | 1.40 MB |
| White Wine Price & Rating (4,594 Vivino white wines: rating and price per vintage vs per wine) | https://www.kaggle.com/datasets/zhenyulin/whitewinepricerating | CC BY-NC-SA 4.0 | 0.84 MB |

## Problem statement
Does paying more for a wine actually buy a better wine, and which regions are overpriced compared to their ratings? Do professional critics and the general public agree, or are consumer ratings biased (sweetness, popularity, "natural" label)? We build a "fair price" for each wine from its rating and flag the best deals and the worst rip-offs.

## S3 paths
- Bucket: `$LAB_BUCKET_NAME` (ours: `user-e-bertin-ece`)
- Raw: `s3://$LAB_BUCKET_NAME/wine/raw/`
- Processed: `s3://$LAB_BUCKET_NAME/wine/processed/silver/` (cleaned) and `.../processed/gold/` (results)

## Reproduction
1. Download raw data (no Kaggle account needed), checks the 1–5 MB rule:
   ```bash
   bash src/01_download.sh        # -> data/raw/
   ```
   Kaggle answers HTTP 404 to downloads coming from the Onyxia cluster: run this step on a personal computer, zip `data/raw/`, drag the zip into the Onyxia VS Code service and unzip it into `data/` before step 2.
2. Upload raw data to S3: `bash src/02_upload_s3.sh $LAB_BUCKET_NAME`
3. Clean the 4 sources into Parquet (silver), logs data quality counts:
   ```bash
   python src/03_silver.py        # add WINE_ROOT=data to run locally without S3
   ```
4. Compute the result tables (gold): price buckets, fair price / deals, overpriced regions, critics vs public, natural wine, vintage effect:
   ```bash
   python src/04_gold.py
   ```
5. Independent verification: recompute the price buckets with pandas from the raw CSV and compare with the Spark gold table (fails with an assertion error on any mismatch):
   ```bash
   mc cp --recursive s3/$LAB_BUCKET_NAME/wine/processed/gold/price_buckets/ data/processed/gold/price_buckets/
   python src/05_verify.py        # prints "VERIFIED: ..." when both agree
   ```
6. Benchmark (alternatives compared on the same question): pandas vs Spark on the raw CSV vs Spark on the silver Parquet, run time and storage size (checks that all three give the same result):
   ```bash
   python src/06_benchmark.py
   ```

Restart: steps 3 and 4 overwrite their output, so any step can be rerun alone once its input exists.

## Repository structure
```text
├── README.md
├── evidence/   # numbered screenshots 01_..., 02_...
├── src/        # all code
└── k8s/        # empty: Spark runs in local mode inside the vscode-pyspark service, no manifest was needed
```
