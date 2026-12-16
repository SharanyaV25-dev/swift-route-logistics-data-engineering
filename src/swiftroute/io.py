"""Spark session setup and table read/write.

Both environments use an Iceberg catalog named `lake`; only its backing
store differs (Hadoop catalog on local disk vs AWS Glue Data Catalog on S3).
So `lake.silver.loads` is read and written the same way everywhere.
"""
from typing import Dict

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from swiftroute.config import BATCH_COLUMN, CATALOG, Settings

ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1"

_COMMON_CONF = {
    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    f"spark.sql.catalog.{CATALOG}": "org.apache.iceberg.spark.SparkCatalog",
    # The source files mix date formats; the lenient legacy parser reads them all.
    "spark.sql.legacy.timeParserPolicy": "LEGACY",
    "spark.sql.session.timeZone": "UTC",
}


def local_spark(settings: Settings, app_name: str = "swiftroute-local") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name).master("local[*]")
        .config("spark.jars.packages", ICEBERG_PACKAGE)
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", settings.warehouse)
        .config("spark.sql.shuffle.partitions", "8")  # small data: avoid 200 tiny tasks
        .config("spark.ui.showConsoleProgress", "false")
    )
    for key, value in _COMMON_CONF.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def glue_spark_conf(settings: Settings) -> Dict[str, str]:
    """Spark conf for an AWS Glue 4.0 job started with --datalake-formats iceberg."""
    conf = dict(_COMMON_CONF)
    conf.update({
        f"spark.sql.catalog.{CATALOG}.catalog-impl": "org.apache.iceberg.aws.glue.GlueCatalog",
        f"spark.sql.catalog.{CATALOG}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        f"spark.sql.catalog.{CATALOG}.warehouse": settings.warehouse,
    })
    return conf


def read_bronze(spark: SparkSession, settings: Settings, table: str, batch_id: str) -> DataFrame:
    """Read one batch of one table as strings, tagged with its batch id.

    inferSchema is off on purpose: guessing types from messy data is how a
    column of IDs silently becomes a column of numbers. Types are set in Silver.
    A header-only file is a valid empty batch and returns zero rows.
    """
    df = (
        spark.read.option("header", True).option("inferSchema", False).option("mode", "PERMISSIVE")
        .csv(settings.bronze_path(table, batch_id))
    )
    return df.withColumn(BATCH_COLUMN, F.lit(batch_id))


def ensure_namespaces(spark: SparkSession, settings: Settings) -> None:
    # SCHEMA, DATABASE and NAMESPACE are synonyms; SCHEMA works in Iceberg and Unity Catalog.
    for db in {settings.silver_db, settings.gold_db, settings.quarantine_db}:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {settings.catalog}.{db}")


def table_exists(spark: SparkSession, identifier: str) -> bool:
    return spark.catalog.tableExists(identifier)


def _writer(df: DataFrame, identifier: str, settings: Settings = None):
    """DataFrameWriterV2 with format-specific table properties.

    Iceberg needs format-version 2 for row-level MERGE/DELETE; Delta (the
    Databricks default format) needs nothing extra.
    """
    writer = df.writeTo(identifier)
    if settings is None or settings.table_format == "iceberg":
        writer = writer.tableProperty("format-version", "2")
    return writer


def replace_table(df: DataFrame, identifier: str, settings: Settings = None) -> None:
    """Atomically create or replace a table (used for Gold).

    Readers see either the old version or the new one, never a half-written
    table (Iceberg snapshot / Delta transaction-log commit).
    """
    _writer(df, identifier, settings).createOrReplace()


def create_if_missing(
    spark: SparkSession, df: DataFrame, identifier: str, partition_column: str = None, settings: Settings = None
) -> None:
    """Create an empty table with df's schema if it does not exist yet."""
    if table_exists(spark, identifier):
        return
    writer = _writer(df.limit(0), identifier, settings)
    if partition_column:
        writer = writer.partitionedBy(F.col(partition_column))
    writer.create()


def merge_by_key(spark: SparkSession, df: DataFrame, identifier: str, primary_key: str, version_column: str) -> None:
    """Upsert into Silver: insert new keys, update a key only if the incoming
    version is strictly newer. Re-running a batch, or receiving an old extract
    again, therefore changes nothing (idempotent)."""
    view = "_merge_src_" + identifier.split(".")[-1]
    df.createOrReplaceTempView(view)
    spark.sql(f"""
        MERGE INTO {identifier} AS t
        USING {view} AS s
        ON t.{primary_key} = s.{primary_key}
        WHEN MATCHED AND s.{version_column} > t.{version_column} THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    spark.catalog.dropTempView(view)


def replace_batch_partition(
    spark: SparkSession, df: DataFrame, identifier: str, batch_id: str, settings: Settings = None
) -> None:
    """Append-only quarantine: keep every batch's rejected rows, but make a
    re-run of the same batch replace its own rows instead of doubling them."""
    create_if_missing(spark, df, identifier, partition_column=BATCH_COLUMN, settings=settings)
    spark.sql(f"DELETE FROM {identifier} WHERE {BATCH_COLUMN} = '{batch_id}'")
    df.writeTo(identifier).append()
