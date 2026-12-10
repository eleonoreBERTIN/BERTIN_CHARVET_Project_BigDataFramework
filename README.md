# Big Data Project – ECE ING4 · Is expensive wine worth it?

## Authors
BERTIN Éléonore · CHARVET Andréa

## Prerequisites
- Onyxia account with S3 storage and a `vscode-pyspark` service (`mc` and the S3 env vars `LAB_BUCKET_NAME`, `AWS_*` are preset)
- Python 3.11+, Java 17, `pip install -r src/requirements.txt` (tested with PySpark 3.5 locally and 4.1.1 on Onyxia)
- The Onyxia service is limited to 2 GiB: before the Spark steps (3, 4, 6) run `export PYSPARK_SUBMIT_ARGS="--driver-memory 512m --conf spark.driver.memoryOverhead=256m pyspark-shell"`
- If S3 answers "access key ID does not exist", reload the credentials: Onyxia > Data storage > settings of the "default" profile > "AWS CLI / shared profile", paste it in the terminal

## Dataset
Four public Kaggle datasets, downloaded on 2026-11-27, **4.98 MB in total** (name · URL · license · size):
- Vivino France – all wines (30,018 wines: price €, rating, region, type) · https://www.kaggle.com/datasets/fredericqiu/vivinoallwineexportfrance · Other – educational use only · 2.56 MB
- Consumer vs Critic: Wine-Searcher 2026 (critic score /100 vs Vivino rating /5) · https://www.kaggle.com/datasets/mrbridge/consumer-vs-critic-wine-searcher-2026 · CC BY-SA 4.0 · 0.17 MB (removed from Kaggle after 2026-11-27; our copy is in `src/data_mirror/`)
- Vivino Wine Data – Top 10 countries (12,205 wines: grape, natural wine) · https://www.kaggle.com/datasets/joshuakalobbowles/vivino-wine-data-top-10-countries-exchina · CC BY 4.0 · 1.40 MB
- White Wine Price & Rating (4,594 white wines: rating per vintage vs per wine) · https://www.kaggle.com/datasets/zhenyulin/whitewinepricerating · CC BY-NC-SA 4.0 · 0.84 MB

## Problem statement
Does paying more for a wine buy a better wine, and which regions are overpriced for their ratings? Do professional critics and the public agree, and are "natural" wines or specific vintages rated differently? We build a "fair price" for each wine from its rating to flag the best deals and the worst rip-offs.

## S3 paths
- Bucket: `$LAB_BUCKET_NAME` (ours: `user-e-bertin-ece`)
- Raw: `s3://$LAB_BUCKET_NAME/wine/raw/`
- Processed: `s3://$LAB_BUCKET_NAME/wine/processed/silver/` (cleaned Parquet) and `.../processed/gold/` (result tables)

## Reproduction
From the repository root, in this order:
```bash
bash src/01_download.sh                    # 1. Kaggle -> data/raw/ (+ 1-5 MB check)
bash src/02_upload_s3.sh $LAB_BUCKET_NAME  # 2. data/raw/ -> S3 wine/raw/
python src/03_silver.py                    # 3. Spark cleaning -> silver
python src/04_gold.py                      # 4. Spark results Q1-Q6 -> gold
mc cp --recursive s3/$LAB_BUCKET_NAME/wine/processed/gold/price_buckets/ data/processed/gold/price_buckets/
python src/05_verify.py                    # 5. pandas check of Q1: VERIFIED
python src/06_benchmark.py                 # 6. pandas vs Spark, CSV vs Parquet
```
- Step 1 on Onyxia: Kaggle answers HTTP 404 to the cluster, so run it on a personal computer, zip `data/raw/`, drag the zip into the VS Code service and unzip it into `data/`.
- Local run without S3: skip step 2 and the `mc cp`, and prefix steps 3, 4 and 6 with `WINE_ROOT=data`.
- Restart: every step overwrites its output, so any step can be rerun alone once its input exists.
- Results: step 4 prints every gold table (screenshots `evidence/03_*`); they are analysed in the report.

## Repository structure
```text
├── README.md
├── evidence/   # screenshots 01_ to 07_ of the Onyxia run
├── src/        # scripts 01-06, common.py, data_mirror/
└── k8s/        # empty: Spark runs in local mode, no manifest needed
```
