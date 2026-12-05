"""Ad-hoc profiling of the customers source file.

Run from the repository root:
    python analysis/01_profile_customers.py
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.master("local[*]").appName("profile_customers").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# Read every column as string: when profiling we want to see the raw values
# exactly as they arrive, before any type conversion hides problems.
customers = spark.read.csv("data/landing/customers.csv", header=True, inferSchema=False)

print("== Schema and sample")
customers.printSchema()
customers.show(5)

print("== Row count vs distinct CustomerID")
print("rows:", customers.count())
print("distinct CustomerID:", customers.select("CustomerID").distinct().count())

print("== Nulls / empty strings per column")
customers.select(
    [F.sum(F.when(F.col(c).isNull() | (F.trim(F.col(c)) == ""), 1).otherwise(0)).alias(c)
     for c in customers.columns]
).show()

print("== Rows with null CustomerID")
customers.filter(F.col("CustomerID").isNull()).show(truncate=False)

# Note: rlike() on a null returns null, and filter() drops nulls,
# so this check only covers non-null values (nulls are checked above).
print("== Non-null CustomerID values that are not a 5-digit number")
customers.filter(~F.col("CustomerID").rlike(r"^\d{5}$")).show()

print("== CustomerIDs that appear more than once (and their countries)")
duplicated_ids = customers.groupBy("CustomerID").count().filter(F.col("count") > 1)
customers.join(duplicated_ids, on="CustomerID").orderBy("CustomerID").show(50, truncate=False)

print("== Exact duplicate rows (same CustomerID AND same Country)")
print(customers.count() - customers.dropDuplicates().count())

print("== Country distribution")
print("distinct countries:", customers.select("Country").distinct().count())
customers.groupBy("Country").count().orderBy(F.desc("count")).show(100, truncate=False)

spark.stop()
