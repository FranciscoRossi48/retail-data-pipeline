"""Ad-hoc checks of the relationships between orders, products and customers.

Run from the repository root:
    python analysis/04_cross_table_checks.py
"""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

# %% Setup
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.master("local[*]").appName("cross_table_checks").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

orders = spark.read.csv("data/landing/orders.csv", header=True).cache()
products = spark.read.csv("data/landing/products.csv", header=True)
customers = spark.read.csv("data/landing/customers.csv", header=True)

# %% Orders -> products: StockCodes without a matching product (raw vs upper-cased)
order_codes = orders.select("StockCode").distinct()
product_codes = products.select("StockCode").distinct()

# left_anti join = rows of the left side that have NO match on the right side
missing_raw = order_codes.join(product_codes, on="StockCode", how="left_anti")
print("order codes missing in products (raw):", missing_raw.count())

order_codes_up = order_codes.select(F.upper("StockCode").alias("code")).distinct()
product_codes_up = product_codes.select(F.upper("StockCode").alias("code")).distinct()
missing_up = order_codes_up.join(product_codes_up, on="code", how="left_anti")
print("order codes missing in products (upper-cased):", missing_up.count())
missing_up.orderBy("code").show(50)

# %% How many order lines / units are affected by the missing products?
orders_up = orders.withColumn("code", F.upper("StockCode"))
affected = orders_up.join(missing_up, on="code", how="inner")
print("affected order lines:", affected.count())
affected.groupBy(
    F.col("CustomerID").isNull().alias("no_customer"),
    (F.col("Quantity").cast("int") < 0).alias("negative_qty"),
).count().show()

# %% Products never ordered
never_ordered = product_codes_up.join(order_codes_up, on="code", how="left_anti")
print("product codes never ordered:", never_ordered.count())

# %% Orders -> customers: CustomerIDs without a matching customer
order_customers = orders.filter(F.col("CustomerID").isNotNull()).select("CustomerID").distinct()
known_customers = customers.filter(F.col("CustomerID").isNotNull()).select("CustomerID").distinct()
print("distinct customers in orders:", order_customers.count())
print("order customers missing in customers:",
      order_customers.join(known_customers, on="CustomerID", how="left_anti").count())
print("customers that never ordered:",
      known_customers.join(order_customers, on="CustomerID", how="left_anti").count())

# %% The 8 customers with two countries: do they buy, and how much?
two_countries = customers.groupBy("CustomerID").agg(
    F.countDistinct("Country").alias("countries"),
    F.collect_set("Country").alias("country_list"),
).filter(F.col("countries") > 1)
orders.join(two_countries, on="CustomerID").groupBy("CustomerID", "country_list").agg(
    F.countDistinct("InvoiceNo").alias("invoices"),
    F.count("*").alias("lines"),
).orderBy("CustomerID").show(truncate=False)

# %% Lines without customer: what kind of lines are they?
orders.filter(F.col("CustomerID").isNull()).groupBy(
    F.regexp_extract("InvoiceNo", r"^([A-Za-z]*)", 1).alias("invoice_prefix"),
    (F.col("Quantity").cast("int") < 0).alias("negative_qty"),
).count().orderBy("invoice_prefix", "negative_qty").show()

# %% Stop Spark
spark.stop()
