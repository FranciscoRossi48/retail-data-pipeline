"""Ad-hoc profiling of the orders source file.

Run from the repository root:
    python analysis/03_profile_orders.py
"""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

# %% Setup
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.master("local[*]").appName("profile_orders").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# %% Read raw file (all columns as string)
orders = spark.read.csv("data/landing/orders.csv", header=True, inferSchema=False)
# The file is read several times below; caching keeps it in memory after the first action.
orders.cache()
orders.printSchema()
orders.show(5, truncate=False)

# %% Row count and exact duplicates
print("rows:", orders.count())
print("exact duplicate rows:", orders.count() - orders.dropDuplicates().count())

# %% Nulls / empty strings per column
orders.select(
    [F.sum(F.when(F.col(c).isNull() | (F.trim(F.col(c)) == ""), 1).otherwise(0)).alias(c)
     for c in orders.columns]
).show()

# %% InvoiceNo format: 6 digits, optionally prefixed by a letter
orders.groupBy(
    F.regexp_extract("InvoiceNo", r"^([A-Za-z]*)", 1).alias("prefix"),
    F.length("InvoiceNo").alias("length"),
).count().orderBy("prefix", "length").show()
orders.filter(F.col("InvoiceNo").startswith("A")).show(truncate=False)

# %% Quantity: numeric? sign? extremes?
qty = orders.withColumn("qty", F.col("Quantity").cast("int"))
print("non-integer Quantity:",
      qty.filter(F.col("Quantity").isNotNull() & F.col("qty").isNull()).count())
qty.select(F.min("qty"), F.max("qty"), F.expr("percentile_approx(qty, 0.5)").alias("median")).show()
qty.groupBy(
    F.col("InvoiceNo").startswith("C").alias("is_cancellation"),
    F.when(F.col("qty") > 0, "positive").when(F.col("qty") < 0, "negative").otherwise("zero")
     .alias("qty_sign"),
).count().orderBy("is_cancellation", "qty_sign").show()

# %% Biggest quantities (absolute value)
qty.orderBy(F.desc(F.abs("qty"))).show(10, truncate=False)

# %% Negative quantities that are NOT cancellations: which StockCodes / customers?
qty.filter((F.col("qty") < 0) & ~F.col("InvoiceNo").startswith("C")) \
    .groupBy(F.col("CustomerID").isNull().alias("no_customer")).count().show()

# %% InvoiceDate: parse with the explicit format M/d/yyyy H:mm
ts = orders.withColumn("ts", F.to_timestamp("InvoiceDate", "M/d/yyyy H:mm"))
print("unparseable dates:", ts.filter(F.col("InvoiceDate").isNotNull() & F.col("ts").isNull()).count())
ts.select(F.min("ts"), F.max("ts")).show()

# %% Inspect the unparseable dates and the other lines of the same invoices
bad = ts.filter(F.col("ts").isNull())
bad.show(truncate=False)
# Every other line of those invoices carries a valid date -> the date can be recovered.
ts.join(bad.select("InvoiceNo"), on="InvoiceNo") \
    .groupBy("InvoiceNo", "InvoiceDate").count().orderBy("InvoiceNo").show(truncate=False)

# %% Lines per month (is the last month complete?)
ts.groupBy(F.date_format("ts", "yyyy-MM").alias("month")).agg(
    F.count("*").alias("lines"),
    F.countDistinct("InvoiceNo").alias("invoices"),
    F.max("ts").alias("last_ts"),
).orderBy("month").show(truncate=False)

# %% Does one invoice always have a single date and a single customer?
per_invoice = orders.groupBy("InvoiceNo").agg(
    F.countDistinct("InvoiceDate").alias("dates"),
    F.countDistinct("CustomerID").alias("customers"),
)
print("invoices with >1 date:", per_invoice.filter(F.col("dates") > 1).count())
print("invoices with >1 customer:", per_invoice.filter(F.col("customers") > 1).count())

# %% CustomerID: share of nulls and format of the non-null values
total = orders.count()
no_customer = orders.filter(F.col("CustomerID").isNull()).count()
print(f"lines without customer: {no_customer} ({no_customer / total:.1%})")
print("non-null CustomerID not 5 digits:",
      orders.filter(~F.col("CustomerID").rlike(r"^\d{5}$")).count())

# %% StockCode: same codes with different letter case? (e.g. 85123a vs 85123A)
codes = orders.select("StockCode").distinct()
print("distinct StockCodes:", codes.count())
print("distinct StockCodes after upper():", codes.select(F.upper("StockCode")).distinct().count())
codes.filter(F.col("StockCode") != F.upper(F.col("StockCode"))).show(10)

# %% Stop Spark
spark.stop()
