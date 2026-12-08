"""AWS Glue job: Silver (Iceberg) -> Gold marts (Iceberg), with quality gates.

Thin wrapper: all logic lives in the `swiftroute` package, shipped to Glue
as swiftroute.zip via --extra-py-files. Run with Glue 4.0 and
--datalake-formats iceberg. The job fails if a grain or revenue check fails.
"""
import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark import SparkConf
from pyspark.context import SparkContext

from swiftroute import gold, io, quality
from swiftroute.config import GLUE_SETTINGS as settings
from swiftroute.config import GOLD_GRAIN, SILVER_TABLES

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
sc = SparkContext.getOrCreate(SparkConf().setAll(list(io.glue_spark_conf(settings).items())))
glue = GlueContext(sc)
spark = glue.spark_session
job = Job(glue)
job.init(args["JOB_NAME"], args)

silver_tables = {s.name: spark.table(settings.silver_table(s.name)) for s in SILVER_TABLES}
marts = gold.build_gold(silver_tables)
for name, df in marts.items():
    io.replace_table(df, settings.gold_table(name))

written = {name: spark.table(settings.gold_table(name)) for name in marts}
quality.check_gold_grain(written, GOLD_GRAIN)
quality.reconcile_revenue(silver_tables["loads"], written)

job.commit()
