# utils/spark_session.py
import os
from pyspark.sql import SparkSession

_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_JAR_PATH = os.path.join(_PROJECT_ROOT, "jars", "postgresql-42.7.3.jar")


def get_spark(app_name: str = "practice", shuffle_partitions: int = 4) -> SparkSession:
    """
    Standard local SparkSession for all practice scripts.

    - local[*]: all available CPU cores
    - shuffle_partitions=4: avoids 200 near-empty partitions on small local data
    - PostgreSQL JAR attached for JDBC exercises (Phase 2 onward)

    Usage:
        from utils.spark_session import get_spark
        spark = get_spark("my-exercise")
    """
    if not os.path.exists(_JAR_PATH):
        raise FileNotFoundError(
            f"PostgreSQL JAR not found: {_JAR_PATH}\n"
            "Run: mkdir -p jars && curl -L -o jars/postgresql-42.7.3.jar "
            "https://jdbc.postgresql.org/download/postgresql-42.7.3.jar"
        )
    return (
        SparkSession.builder
        .master("local[*]")
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.jars", _JAR_PATH)
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def get_delta_spark(app_name: str = "practice-delta") -> SparkSession:
    """
    SparkSession with Delta Lake extensions enabled.
    Required for Phase 3 onward exercises that read or write Delta tables.

    Usage:
        from utils.spark_session import get_delta_spark
        spark = get_delta_spark("delta-exercise")
    """
    from delta import configure_spark_with_delta_pip

    if not os.path.exists(_JAR_PATH):
        raise FileNotFoundError(
            f"PostgreSQL JAR not found: {_JAR_PATH}\n"
            "Run: mkdir -p jars && curl -L -o jars/postgresql-42.7.3.jar "
            "https://jdbc.postgresql.org/download/postgresql-42.7.3.jar"
        )
    builder = (
        SparkSession.builder
        .master("local[*]")
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.jars", _JAR_PATH)
        .config("spark.ui.showConsoleProgress", "false")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()