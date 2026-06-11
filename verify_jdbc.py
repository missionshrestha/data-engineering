# verify_jdbc.py
import os
from pyspark.sql import SparkSession

# spark.jars requires an absolute path — relative paths are silently ignored
JAR_PATH = os.path.abspath("jars/postgresql-42.7.3.jar")
print(f"JAR path:   {JAR_PATH}")
print(f"JAR exists: {os.path.exists(JAR_PATH)}")

if not os.path.exists(JAR_PATH):
    raise FileNotFoundError(
        f"JAR not found: {JAR_PATH}\n"
        "Create jars/ and run the curl download step."
    )

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("verify-jdbc")
    .config("spark.jars", JAR_PATH)
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

JDBC_OPTS = {
    "url":      "jdbc:postgresql://localhost:5432/practice",
    "user":     "localuser",
    "password": "localpass",
    "driver":   "org.postgresql.Driver",
}

spark.range(5).toDF("id") \
    .write.format("jdbc") \
    .options(**JDBC_OPTS) \
    .option("dbtable", "spark_test") \
    .mode("overwrite") \
    .save()
print("Write: OK")

result = (
    spark.read
    .format("jdbc")
    .options(**JDBC_OPTS)
    .option("dbtable", "spark_test")
    .load()
)
result.show()
assert result.count() == 5

spark.stop()
print("JDBC verified.")