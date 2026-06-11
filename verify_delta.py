# verify_delta.py
import os
import tempfile
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

builder = (
    SparkSession.builder
    .master("local[*]")
    .appName("verify-delta")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.shuffle.partitions", "4")
)

# Downloads Delta JARs on first run (~30 seconds) — cached after that
spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("WARN")

path = tempfile.mkdtemp() + "/test_delta"

spark.range(5).write.format("delta").save(path)
print(f"Written to: {path}")

df = spark.read.format("delta").load(path)
df.show()

log_files = sorted(os.listdir(f"{path}/_delta_log"))
print(f"Transaction log files: {log_files}")

assert "00000000000000000000.json" in log_files, \
    "Delta log missing — session extensions not loaded correctly"

spark.stop()
print("Delta Lake verified.")