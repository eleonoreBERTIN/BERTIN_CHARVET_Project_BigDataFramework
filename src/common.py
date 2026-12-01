"""Shared Spark session and paths for the pipeline scripts.

On Onyxia, data lives in s3a://$LAB_BUCKET_NAME/wine. Set WINE_ROOT=data to run locally on data/raw.
"""
import os
from pyspark.sql import SparkSession

ROOT = os.environ.get("WINE_ROOT") or f"s3a://{os.environ['LAB_BUCKET_NAME']}/wine"


def spark_session(app):
    b = SparkSession.builder.master("local[*]").appName(app).config("spark.sql.session.timeZone", "UTC")
    if ROOT.startswith("s3a://"):
        ep = os.environ.get("AWS_S3_ENDPOINT", "s3.seaweedfs.adm.adaltas.cloud")
        ep = ep if ep.startswith("http") else "https://" + ep
        b = (b.config("spark.hadoop.fs.s3a.endpoint", ep)
             .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
             .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
             .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
             .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                     "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
             .config("spark.hadoop.fs.s3a.path.style.access", "true")
             .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def log(*a):
    print("##", *a, flush=True)
