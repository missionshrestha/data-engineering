# verify_tpch.py
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField,
    LongType, IntegerType, DoubleType, StringType, DateType,
)

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("verify-tpch")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

orders_schema = StructType([
    StructField("o_orderkey",      LongType(),    False),
    StructField("o_custkey",       LongType(),    False),
    StructField("o_orderstatus",   StringType(),  False),
    StructField("o_totalprice",    DoubleType(),  False),
    StructField("o_orderdate",     DateType(),    False),
    StructField("o_orderpriority", StringType(),  False),
    StructField("o_clerk",         StringType(),  False),
    StructField("o_shippriority",  IntegerType(), False),
    StructField("o_comment",       StringType(),  False),
])

orders = spark.read.csv("data/tpch/orders.tbl", sep="|", schema=orders_schema)

count = orders.count()
print(f"Orders row count: {count:,}")
assert count == 150_000, f"Expected 150,000 rows, got {count}"

orders.show(5)
orders.printSchema()
spark.stop()
print("TPC-H verified.")