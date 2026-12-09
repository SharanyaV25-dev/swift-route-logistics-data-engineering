"""SwiftRoute pipeline logic.

Everything in this package is environment-agnostic: functions take Spark
DataFrames in and return DataFrames out. Only the runners in `jobs/` know
whether they run on a laptop or on AWS Glue.
"""
