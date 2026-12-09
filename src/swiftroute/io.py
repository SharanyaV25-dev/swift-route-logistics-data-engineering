"""Spark session setup and table read/write.

Both environments use an Iceberg catalog named `lake`; only its backing
store differs (Hadoop catalog on local disk vs AWS Glue Data Catalog on S3).
So `lake.silver.loads` is read and written the same way everywhere.
"""
from typing import Dict

from pyspark.sql import DataFrame, SparkSession

from swiftroute.config import CATALOG, Settings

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


def read_bronze(spark: SparkSession, settings: Settings, table: str) -> DataFrame:
    """Read every CSV under bronze/<table>/ as strings (types are set in Silver).

    inferSchema is off on purpose: guessing types from messy data is how a
    column of IDs silently becomes a column of numbers.
    """
    path = f"{settings.bronze_root}/{table}/*.csv"
    return spark.read.option("header", True).option("inferSchema", False).option("mode", "PERMISSIVE").csv(path)


def ensure_namespaces(spark: SparkSession, settings: Settings) -> None:
    for db in {settings.silver_db, settings.gold_db, settings.quarantine_db}:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{db}")


def silver_writer(spark: SparkSession, settings: Settings):
    """Return a `materialize` callback for silver.build_silver that writes
    the clean and quarantine tables, then hands back the stored clean table."""
    def materialize(name: str, clean: DataFrame, quarantine: DataFrame) -> DataFrame:
        replace_table(clean, settings.silver_table(name))
        replace_table(quarantine, settings.quarantine_table(name))
        return spark.table(settings.silver_table(name))
    return materialize


def replace_table(df: DataFrame, identifier: str) -> None:
    """Atomically create or replace an Iceberg v2 table.

    Readers see either the old snapshot or the new one, never a half-written table.
    """
    df.writeTo(identifier).tableProperty("format-version", "2").createOrReplace()
