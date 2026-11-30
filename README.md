# Big Data Project – ECE ING4 · Is expensive wine worth it?

## Authors
- BERTIN Éléonore
- CHARVET Andréa

## Prerequisites
- Onyxia account with S3 (MinIO) storage
- Python 3.11+, Spark (details to come with the pipeline)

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
- Raw: `s3://<bucket>/wine/raw/` _TODO_
- Processed: `s3://<bucket>/wine/processed/` _TODO_

## Reproduction
1. Download raw data (no Kaggle account needed), checks the 1–5 MB rule:
   ```bash
   bash src/01_download.sh        # -> data/raw/
   ```
2. _TODO: upload to S3, run pipeline_

## Repository structure
```text
├── README.md
├── evidence/   # numbered screenshots 01_..., 02_...
├── src/        # all code
└── k8s/        # Kubernetes manifests
```
