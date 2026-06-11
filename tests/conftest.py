# tests/conftest.py
import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """
    Single SparkSession shared across the entire test run.

    scope="session":
      Created once when the first test runs, torn down after the last.
      SparkSession cold-start is 15-30s — never create one per test.

    Configuration:
      local[2]              — two cores is sufficient for unit tests
      shuffle_partitions=2  — no 200 near-empty partitions on tiny test data
      ui.enabled=false      — no web UI overhead
      log level ERROR       — only real errors surface
    """
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("test-suite")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()