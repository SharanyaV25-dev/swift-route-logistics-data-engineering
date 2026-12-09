"""AWS Glue job: Bronze (S3 CSV) -> Silver + quarantine (Iceberg, Glue Catalog).

Thin wrapper: all logic lives in the `swiftroute` package, shipped to Glue
as swiftroute.zip via --extra-py-files. Run with Glue 4.0 and
--datalake-formats iceberg.
"""
import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark import SparkConf
from pyspark.context import SparkContext

from swiftroute import io, silver
from swiftroute.config import GLUE_SETTINGS as settings
from swiftroute.config import SILVER_TABLES

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
sc = SparkContext.getOrCreate(SparkConf().setAll(list(io.glue_spark_conf(settings).items())))
glue = GlueContext(sc)
spark = glue.spark_session
job = Job(glue)
job.init(args["JOB_NAME"], args)

io.ensure_namespaces(spark, settings)
raw = {s.name: io.read_bronze(spark, settings, s.name) for s in SILVER_TABLES}
silver.build_silver(raw, materialize=io.silver_writer(spark, settings))
for spec in SILVER_TABLES:
    print(f"silver {spec.name}: {spark.table(settings.silver_table(spec.name)).count():,} rows")

job.commit()
