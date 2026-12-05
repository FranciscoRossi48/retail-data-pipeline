"""Ad-hoc profiling of the products source file.

Run from the repository root:
    python analysis/02_profile_products.py
"""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

# %% Setup
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.master("local[*]").appName("profile_products").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# %% Read raw file (all columns as string)
products = spark.read.csv("data/landing/products.csv", header=True, inferSchema=False)
products.printSchema()
products.show(10, truncate=False)

# %% Row count vs distinct StockCode
print("rows:", products.count())
print("distinct StockCode:", products.select("StockCode").distinct().count())
print("exact duplicate rows:", products.count() - products.dropDuplicates().count())

# %% Nulls / empty strings per column
products.select(
    [F.sum(F.when(F.col(c).isNull() | (F.trim(F.col(c)) == ""), 1).otherwise(0)).alias(c)
     for c in products.columns]
).show()

# %% UnitPrice: is it always a valid number? Range?
# try_cast-like behaviour: cast() returns null when the string is not a number.
prices = products.withColumn("price", F.col("UnitPrice").cast("double"))
print("non-numeric UnitPrice:",
      prices.filter(F.col("UnitPrice").isNotNull() & F.col("price").isNull()).count())
prices.select(F.min("price"), F.max("price"), F.avg("price")).show()
print("price <= 0:", prices.filter(F.col("price") <= 0).count())
prices.filter(F.col("price") <= 0).show(20, truncate=False)

# %% UnitPrice distribution in buckets of 0.5
# Finding: prices look uniformly distributed between 0 and 5 (synthetic data).
prices.groupBy((F.floor(F.col("price") * 2) / 2).alias("bucket")).count().orderBy("bucket").show()

# %% StockCode format: regular products are 5 digits, optionally followed by letters
non_standard = products.filter(~F.col("StockCode").rlike(r"^\d{5}[A-Za-z]*$"))
print("non-standard StockCodes:", non_standard.select("StockCode").distinct().count())
non_standard.orderBy("StockCode").show(50, truncate=False)

# %% StockCodes with more than one row: how many rows / distinct prices / descriptions?
per_code = products.groupBy("StockCode").agg(
    F.count("*").alias("rows"),
    F.countDistinct("UnitPrice").alias("distinct_prices"),
    F.countDistinct("Description").alias("distinct_descriptions"),
)
per_code.filter(F.col("rows") > 1).groupBy("rows").count().orderBy("rows").show()
print("codes with >1 distinct price:", per_code.filter(F.col("distinct_prices") > 1).count())
print("codes with >1 distinct description:",
      per_code.filter(F.col("distinct_descriptions") > 1).count())

# %% Look at a few multi-row codes in detail (file order preserved)
products.filter(F.col("StockCode").isin("20713", "23084", "21830", "22423")) \
    .show(40, truncate=False)

# %% Descriptions that are not upper case (in this dataset, usually manual notes)
lower = products.filter(
    F.col("Description").isNotNull() & (F.col("Description") != F.upper(F.col("Description")))
)
print("non-upper-case descriptions:", lower.count())
lower.show(60, truncate=False)

# %% How many "valid-looking" rows (non-null, upper-case description) per StockCode?
# Heuristic, not perfect: "?" counts as upper case, and some real products
# contain lower-case letters (e.g. "ESSENTIAL BALM 3.5g TIN IN ENVELOPE").
is_valid = F.col("Description").isNotNull() & (F.col("Description") == F.upper(F.col("Description")))
valid_per_code = products.groupBy("StockCode").agg(
    F.sum(is_valid.cast("int")).alias("valid_rows")
)
valid_per_code.groupBy("valid_rows").count().orderBy("valid_rows").show()
valid_per_code.filter(F.col("valid_rows") > 1) \
    .join(products.filter(is_valid), on="StockCode") \
    .orderBy("StockCode").show(20, truncate=False)

# %% Descriptions with leading / trailing spaces
print("descriptions with surrounding spaces:",
      products.filter(F.col("Description") != F.trim(F.col("Description"))).count())

# %% Stop Spark
spark.stop()
