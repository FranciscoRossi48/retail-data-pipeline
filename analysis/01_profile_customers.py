"""Ad-hoc profiling of the customers source file.

Run from the repository root:
    python analysis/01_profile_customers.py

The "# %%" markers split the script into cells that can be run one by one
in VS Code (interactive window), while it remains a plain Python script.
"""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

# %% Setup
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.master("local[*]").appName("profile_customers").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# %% Read raw file
# Read every column as string: when profiling we want to see the raw values
# exactly as they arrive, before any type conversion hides problems.
customers = spark.read.csv("data/landing/customers.csv", header=True, inferSchema=False)

print("== Schema and sample")
customers.printSchema()
customers.show(5)

# %% Row count vs distinct CustomerID
print("rows:", customers.count())
print("distinct CustomerID:", customers.select("CustomerID").distinct().count())

# %% Nulls / empty strings per column
customers.select(
    [F.sum(F.when(F.col(c).isNull() | (F.trim(F.col(c)) == ""), 1).otherwise(0)).alias(c)
     for c in customers.columns]
).show()

# %% Rows with null CustomerID
customers.filter(F.col("CustomerID").isNull()).show(truncate=False)

# %% Non-null CustomerID values that are not a 5-digit number
# Note: rlike() on a null returns null, and filter() drops nulls,
# so this check only covers non-null values (nulls are checked above).
customers.filter(~F.col("CustomerID").rlike(r"^\d{5}$")).show()

# %% CustomerIDs that appear more than once (and their countries)
duplicated_ids = customers.groupBy("CustomerID").count().filter(F.col("count") > 1)
customers.join(duplicated_ids, on="CustomerID").orderBy("CustomerID").show(50, truncate=False)

# %% Exact duplicate rows (same CustomerID AND same Country)
print(customers.count() - customers.dropDuplicates().count())

# %% Country distribution
print("distinct countries:", customers.select("Country").distinct().count())
customers.groupBy("Country").count().orderBy(F.desc("count")).show(100, truncate=False)

# %% Stop Spark
spark.stop()
