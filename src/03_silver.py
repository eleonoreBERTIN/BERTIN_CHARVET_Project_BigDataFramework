"""Silver layer: clean the 4 raw sources, write them as Parquet and log data quality counts.

Usage: python src/03_silver.py   (reads <ROOT>/raw, writes <ROOT>/processed/silver)
"""
from pyspark.sql import functions as F
from common import ROOT, spark_session, log

spark = spark_session("wine-silver")
SILVER = f"{ROOT}/processed/silver"


def read(path):
    df = spark.read.option("header", True).option("multiLine", True).option("escape", '"').csv(f"{ROOT}/raw/{path}")
    bom = [c for c in df.columns if c.startswith("﻿")]
    if bom:
        log(path, "UTF-8 BOM in header column:", bom)
    return df.toDF(*[c.lstrip("﻿").strip() for c in df.columns])


def blank_to_null(c):
    c = F.trim(F.col(c))
    return F.when(c != "", c)


def vintage(c):
    """'2018' -> 2018, 'N.V.' / '' -> null (non-vintage wine)."""
    return F.when(F.trim(F.col(c)).rlike(r"^(19|20)\d{2}$"), F.trim(F.col(c)).cast("int"))


def save(df, name):
    df.write.mode("overwrite").parquet(f"{SILVER}/{name}")
    log(name, "written:", spark.read.parquet(f"{SILVER}/{name}").count(), "rows")


# 1. Vivino France: price in EUR, vintage hidden at the end of the product name
fr = read("vivinoallwineexportfrance/vivinoAllWineExportFrance.csv")
log("wines_fr raw:", fr.count(), "| empty winery:", fr.filter(blank_to_null("Name_domain").isNull()).count(),
    "| empty country:", fr.filter(blank_to_null("Country").isNull()).count())
wines_fr = (fr.select(
        blank_to_null("Name_domain").alias("winery"),
        F.trim("Product_name").alias("wine"),
        F.regexp_extract("Product_name", r"((19|20)\d{2})\s*$", 1).alias("year_txt"),
        blank_to_null("Region").alias("region"),
        blank_to_null("Country").alias("country"),
        F.col("Average_rating").cast("double").alias("rating"),
        F.col("Number_of_rates").cast("int").alias("n_ratings"),
        F.col("Price").cast("double").alias("price_eur"),
        F.lower(F.trim("Type")).alias("type"))
    .withColumn("vintage", vintage("year_txt")).drop("year_txt"))
log("wines_fr non-vintage (no year in name):", wines_fr.filter("vintage is null").count(),
    "| rating<=0 or price<=0:", wines_fr.filter("rating <= 0 or price_eur <= 0").count())
before = wines_fr.count()
wines_fr = wines_fr.filter("winery is not null and rating > 0 and price_eur > 0").dropDuplicates()
log("wines_fr dropped (null winery, bad values, duplicates):", before - wines_fr.count())
save(wines_fr, "wines_fr")

# 2. Vivino top 10 countries: grape + natural flag; Wine_ID identifies the wine, not the vintage
w = read("vivino-wine-data-top-10-countries-exchina/vivino_top_ten.csv")
log("wines_world raw:", w.count(), "| Year 'N.V.':", w.filter(F.trim("Year") == "N.V.").count(),
    "| Year empty:", w.filter(blank_to_null("Year").isNull()).count(),
    "| Wine name with extra spaces:", w.filter(F.col("Wine") != F.trim("Wine")).count())
wines_world = w.select(
    F.col("Wine_ID").cast("long").alias("wine_id"),
    F.trim("Winery").alias("winery"),
    F.trim("Wine").alias("wine"),
    vintage("Year").alias("vintage"),
    F.col("Rating").cast("double").alias("rating"),
    F.col("Reviews").cast("int").alias("n_ratings"),
    F.col("Price").cast("double").alias("price"),
    blank_to_null("Region").alias("region"),
    blank_to_null("Primary_Grape").alias("grape"),
    (F.lower(F.trim("Natural")) == "true").alias("is_natural"),
    blank_to_null("Country").alias("country"),
    F.lower(F.trim("Style")).alias("style"))
before = wines_world.count()
wines_world = wines_world.dropDuplicates(["wine_id", "vintage"])
log("wines_world duplicate (wine_id, vintage) dropped:", before - wines_world.count())
save(wines_world, "wines_world")

# 3. White wines: rating of one vintage vs rating of the wine over all vintages
ww = read("whitewinepricerating/white-wine-price-rating.csv")
log("white_vintages raw:", ww.count(), "| VintagePrice == WinePrice:",
    ww.filter(F.col("VintagePrice").cast("double") == F.col("WinePrice").cast("double")).count(),
    "(price column duplicated, kept once) | empty region:", ww.filter(blank_to_null("Region").isNull()).count(),
    "| Year 'N.V.':", ww.filter(F.trim("Year") == "N.V.").count())
white = ww.select(
    F.trim("Winery").alias("winery"),
    F.trim("WineName").alias("wine"),
    vintage("Year").alias("vintage"),
    blank_to_null("Region").alias("region"),
    F.col("VintageRating").cast("double").alias("vintage_rating"),
    F.col("VintageRatingCount").cast("int").alias("vintage_n_ratings"),
    F.col("WineRating").cast("double").alias("wine_rating"),
    F.col("WineRatingCount").cast("int").alias("wine_n_ratings"),
    F.col("WinePrice").cast("double").alias("price")).dropDuplicates()
save(white, "white_vintages")

# 4. Critics (Wine-Searcher score /100) vs public (Vivino rating /5), joined on the query used by the source author
viv = read("consumer-vs-critic-wine-searcher-2026/vivino_sample_300.csv")
ws = read("consumer-vs-critic-wine-searcher-2026/wine_searcher_iconic_2026.csv")
log("critic source rows:", ws.count(), "| no critic score:", ws.filter(blank_to_null("score").isNull()).count(),
    "| scraper error:", ws.filter(blank_to_null("error").isNotNull()).count(),
    "| currencies:", [r[0] for r in ws.select("cheapestPriceCurrency").distinct().collect()])
critic = (viv.select(
        F.trim("ws_query").alias("key"), F.trim("full_name").alias("wine"), F.trim("winery_name").alias("winery"),
        F.col("rating").cast("double").alias("public_rating"),
        F.col("ratings_count").cast("int").alias("public_n_ratings"),
        F.lower(F.trim("wine_type")).alias("type"), blank_to_null("region").alias("region"),
        blank_to_null("country").alias("country"))
    .join(ws.select(
        F.trim("inputValue").alias("key"),
        # Counts are stored as "10.0" and some cells are empty: Spark 4 (ANSI mode) refuses both in a cast.
        blank_to_null("score").cast("double").alias("critic_score"),
        blank_to_null("criticReviewsCount").cast("double").cast("int").alias("critic_n_reviews"),
        blank_to_null("cheapestPriceAmount").cast("double").alias("price"),
        F.trim("cheapestPriceCurrency").alias("currency")), "key")
    .filter("critic_score is not null and public_rating > 0").drop("key").dropDuplicates(["wine"]))
log("critic_vs_public matched rows:", critic.count(), "of", viv.count(), "Vivino rows")
save(critic, "critic_vs_public")

log("DONE")
spark.stop()
