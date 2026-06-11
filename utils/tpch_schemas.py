# utils/tpch_schemas.py
import os
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import (
    StructType, StructField,
    LongType, IntegerType, DoubleType, StringType, DateType,
)

ORDERS_SCHEMA = StructType([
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

CUSTOMER_SCHEMA = StructType([
    StructField("c_custkey",    LongType(),    False),
    StructField("c_name",       StringType(),  False),
    StructField("c_address",    StringType(),  False),
    StructField("c_nationkey",  IntegerType(), False),
    StructField("c_phone",      StringType(),  False),
    StructField("c_acctbal",    DoubleType(),  False),
    StructField("c_mktsegment", StringType(),  False),
    StructField("c_comment",    StringType(),  False),
])

LINEITEM_SCHEMA = StructType([
    StructField("l_orderkey",      LongType(),    False),
    StructField("l_partkey",       LongType(),    False),
    StructField("l_suppkey",       LongType(),    False),
    StructField("l_linenumber",    IntegerType(), False),
    StructField("l_quantity",      DoubleType(),  False),
    StructField("l_extendedprice", DoubleType(),  False),
    StructField("l_discount",      DoubleType(),  False),
    StructField("l_tax",           DoubleType(),  False),
    StructField("l_returnflag",    StringType(),  False),
    StructField("l_linestatus",    StringType(),  False),
    StructField("l_shipdate",      DateType(),    False),
    StructField("l_commitdate",    DateType(),    False),
    StructField("l_receiptdate",   DateType(),    False),
    StructField("l_shipinstruct",  StringType(),  False),
    StructField("l_shipmode",      StringType(),  False),
    StructField("l_comment",       StringType(),  False),
])

NATION_SCHEMA = StructType([
    StructField("n_nationkey", IntegerType(), False),
    StructField("n_name",      StringType(),  False),
    StructField("n_regionkey", IntegerType(), False),
    StructField("n_comment",   StringType(),  True),
])

REGION_SCHEMA = StructType([
    StructField("r_regionkey", IntegerType(), False),
    StructField("r_name",      StringType(),  False),
    StructField("r_comment",   StringType(),  True),
])

SUPPLIER_SCHEMA = StructType([
    StructField("s_suppkey",   LongType(),    False),
    StructField("s_name",      StringType(),  False),
    StructField("s_address",   StringType(),  False),
    StructField("s_nationkey", IntegerType(), False),
    StructField("s_phone",     StringType(),  False),
    StructField("s_acctbal",   DoubleType(),  False),
    StructField("s_comment",   StringType(),  False),
])

PART_SCHEMA = StructType([
    StructField("p_partkey",     LongType(),    False),
    StructField("p_name",        StringType(),  False),
    StructField("p_mfgr",        StringType(),  False),
    StructField("p_brand",       StringType(),  False),
    StructField("p_type",        StringType(),  False),
    StructField("p_size",        IntegerType(), False),
    StructField("p_container",   StringType(),  False),
    StructField("p_retailprice", DoubleType(),  False),
    StructField("p_comment",     StringType(),  False),
])

PARTSUPP_SCHEMA = StructType([
    StructField("ps_partkey",    LongType(),    False),
    StructField("ps_suppkey",    LongType(),    False),
    StructField("ps_availqty",   IntegerType(), False),
    StructField("ps_supplycost", DoubleType(),  False),
    StructField("ps_comment",    StringType(),  False),
])

_SCHEMAS: dict = {
    "orders":   ORDERS_SCHEMA,
    "customer": CUSTOMER_SCHEMA,
    "lineitem": LINEITEM_SCHEMA,
    "nation":   NATION_SCHEMA,
    "region":   REGION_SCHEMA,
    "supplier": SUPPLIER_SCHEMA,
    "part":     PART_SCHEMA,
    "partsupp": PARTSUPP_SCHEMA,
}

_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_DEFAULT_DATA_DIR = os.path.join(_PROJECT_ROOT, "data", "tpch")


def read_tpch(spark: SparkSession, table: str, data_dir: str = None) -> DataFrame:
    """
    Read a TPC-H table from disk with the correct schema applied.

    Args:
        spark:    Active SparkSession
        table:    One of: orders, customer, lineitem, nation,
                  region, supplier, part, partsupp
        data_dir: Path override. Defaults to data/tpch/ in project root.

    Usage:
        from utils.tpch_schemas import read_tpch
        orders   = read_tpch(spark, "orders")
        nation   = read_tpch(spark, "nation")
        lineitem = read_tpch(spark, "lineitem")
    """
    if table not in _SCHEMAS:
        raise ValueError(
            f"Unknown table '{table}'. Available: {sorted(_SCHEMAS.keys())}"
        )
    data_dir = data_dir or _DEFAULT_DATA_DIR
    path = os.path.join(data_dir, f"{table}.tbl")
    if not os.path.exists(path):
        raise FileNotFoundError(
            f"TPC-H file not found: {path}\n"
            "Generate the data:\n"
            "  cd tpch-dbgen && ./build/dbgen -s 0.1 -f\n"
            "  mv *.tbl /path/to/project/data/tpch/"
        )
    return spark.read.csv(path, sep="|", schema=_SCHEMAS[table])