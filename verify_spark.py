# verify_spark.py
from pyspark.sql import SparkSession
import pyspark

print(f"PySpark version: {pyspark.__version__}")

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("verify-spark")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print(f"Spark version: {spark.version}")
spark.range(10).show()

print("\nSpark UI: http://localhost:4040")
print("Open this in your browser while the script is running.")
print("You will use this UI throughout the syllabus.")

spark.stop()
print("Done.")