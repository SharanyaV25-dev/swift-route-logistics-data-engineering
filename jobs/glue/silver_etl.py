"""AWS Glue job: one Bronze batch (S3 CSV) -> MERGE into Silver + quarantine (Iceberg).

Arguments: --JOB_NAME, --batch_id (e.g. 2026-10-02).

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

from swiftroute import io, pipeline
from swiftroute.config import GLUE_SETTINGS as settings

args = getResolvedOptions(sys.argv, ["JOB_NAME", "batch_id"])
sc = SparkContext.getOrCreate(SparkConf().setAll(list(io.glue_spark_conf(settings).items())))
glue = GlueContext(sc)
spark = glue.spark_session
job = Job(glue)
job.init(args["JOB_NAME"], args)

for row in pipeline.run_silver_batch(spark, settings, args["batch_id"]):
    print(row)  # lands in CloudWatch: the per-table reconciliation for this batch

job.commit()
