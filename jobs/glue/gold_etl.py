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

from swiftroute import io, pipeline
from swiftroute.config import GLUE_SETTINGS as settings

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
sc = SparkContext.getOrCreate(SparkConf().setAll(list(io.glue_spark_conf(settings).items())))
glue = GlueContext(sc)
spark = glue.spark_session
job = Job(glue)
job.init(args["JOB_NAME"], args)

print(pipeline.run_gold(spark, settings))  # raises (job fails) if a grain or revenue check fails

job.commit()
