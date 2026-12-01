"""Gold layer: answer the research questions from the silver tables.

Usage: python src/04_gold.py   (reads <ROOT>/processed/silver, writes <ROOT>/processed/gold)
"""
from pyspark.sql import Window, functions as F
from common import ROOT, spark_session, log

spark = spark_session("wine-gold")
silver = lambda t: spark.read.parquet(f"{ROOT}/processed/silver/{t}")
GOLD = f"{ROOT}/processed/gold"


def save(df, name, show=None, order=None):
    df.write.mode("overwrite").parquet(f"{GOLD}/{name}")
    out = spark.read.parquet(f"{GOLD}/{name}")
    log(name, "written:", out.count(), "rows")
    if show:
        out.orderBy(*(order or [])).show(show, truncate=45)


fr = silver("wines_fr")

# Q1. Does paying more buy a better wine? Mean rating per price bucket.
bucket = (F.when(F.col("price_eur") < 10, "a. <10").when(F.col("price_eur") < 20, "b. 10-20")
          .when(F.col("price_eur") < 50, "c. 20-50").when(F.col("price_eur") < 100, "d. 50-100")
          .when(F.col("price_eur") < 300, "e. 100-300").otherwise("f. 300+"))
price_buckets = fr.groupBy(bucket.alias("price_bucket_eur")).agg(
    F.count("*").alias("n_wines"), F.round(F.avg("rating"), 3).alias("avg_rating"),
    F.round(F.avg("price_eur"), 2).alias("avg_price_eur"))
log("corr(log price, rating):", round(fr.select(F.corr(F.log("price_eur"), "rating")).first()[0], 3))
save(price_buckets, "price_buckets", show=10, order=["price_bucket_eur"])

# Q2. "Fair price": per wine type, fit log(price) = a + b * rating (least squares), compare real price to it.
fit = fr.groupBy("type").agg(
    (F.covar_samp("rating", F.log("price_eur")) / F.var_samp("rating")).alias("b"),
    F.avg("rating").alias("mx"), F.avg(F.log("price_eur")).alias("my"))
fit = fit.withColumn("a", F.col("my") - F.col("b") * F.col("mx"))
deals = (fr.join(fit.select("type", "a", "b"), "type")
         .withColumn("fair_price_eur", F.round(F.exp(F.col("a") + F.col("b") * F.col("rating")), 2))
         .withColumn("price_ratio", F.round(F.col("price_eur") / F.col("fair_price_eur"), 3))
         .drop("a", "b"))
reliable = deals.filter("n_ratings >= 200")  # enough votes for the rating to mean something
cols = ["winery", "wine", "region", "type", "rating", "n_ratings", "price_eur", "fair_price_eur", "price_ratio"]
save(reliable.select(*cols), "fair_price", show=10, order=["price_ratio"])
log("worst rip-offs:")
reliable.select(*cols).orderBy(F.desc("price_ratio")).show(5, truncate=45)

# Q3. Which French regions are overpriced for their rating? (median ratio > 1 = you pay for the name)
regions = (deals.filter("country = 'France'").groupBy("region").agg(
        F.count("*").alias("n_wines"), F.round(F.avg("rating"), 3).alias("avg_rating"),
        F.percentile_approx("price_eur", 0.5).alias("median_price_eur"),
        F.round(F.percentile_approx("price_ratio", 0.5), 3).alias("median_price_ratio"))
    .filter("n_wines >= 30"))
save(regions, "region_value", show=8, order=[F.desc("median_price_ratio")])

# Q4. Do critics and the public agree? Compare z-scores of the critic score (/100) and the Vivino rating (/5).
cp = silver("critic_vs_public")
z = lambda c: (F.col(c) - F.avg(c).over(Window.partitionBy())) / F.stddev(c).over(Window.partitionBy())
cp = cp.withColumn("gap_critic_minus_public", F.round(z("critic_score") - z("public_rating"), 3))
log("critic vs public: n =", cp.count(), "| corr =", round(cp.select(F.corr("critic_score", "public_rating")).first()[0], 3))
save(cp.select("wine", "type", "critic_score", "public_rating", "public_n_ratings", "gap_critic_minus_public"),
     "critic_vs_public", show=5, order=[F.desc("gap_critic_minus_public")])
log("public loves it more than critics:")
cp.orderBy("gap_critic_minus_public").select("wine", "critic_score", "public_rating", "gap_critic_minus_public").show(5, truncate=45)

# Q5. Is "natural wine" rated better? Compare within each style to avoid mixing reds and sparkling.
natural = silver("wines_world").groupBy("style", "is_natural").agg(
    F.count("*").alias("n_wines"), F.round(F.avg("rating"), 3).alias("avg_rating"),
    F.round(F.avg("price"), 2).alias("avg_price"))
save(natural, "natural_wine", show=20, order=["style", "is_natural"])

# Q6. Which white-wine vintages beat the wine's own average rating?
vint = (silver("white_vintages").filter("vintage is not null")
        .withColumn("delta", F.col("vintage_rating") - F.col("wine_rating"))
        .groupBy("vintage").agg(F.count("*").alias("n_wines"), F.round(F.avg("delta"), 3).alias("avg_vintage_minus_wine"))
        .filter("n_wines >= 30"))
save(vint, "white_vintage_effect", show=20, order=["vintage"])

log("DONE")
spark.stop()
