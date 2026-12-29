"""
ETL Job: Merge Data and Supplemental
Joins preprocessed customer data with supplemental data on application_id
and outputs final merged dataset as parquet to S3.
"""

import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.context import SparkContext

# Parameterizing job name, database name and output path for environment flexibility
args = getResolvedOptions(sys.argv, [
    'JOB_NAME',
    'database',
    'output_path'
])

# Initialize Glue context
sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'])

# Read preprocessed data from catalog
data_dyf = glueContext.create_dynamic_frame.from_catalog(
    database=args['database'],
    table_name='data_preprocessed'
)
supplemental_dyf = glueContext.create_dynamic_frame.from_catalog(
    database=args['database'],
    table_name='supplemental_preprocessed'
)

# Convert to DataFrames for join operation
data_df = data_dyf.toDF()
supplemental_df = supplemental_dyf.toDF()

# Left join on application_id (keep all data records, add supplemental where available)
merged_df = data_df.join(
    supplemental_df,
    on='application_id',
    how='left'
)

# Convert back to DynamicFrame and write to S3 as parquet
merged_dyf = DynamicFrame.fromDF(merged_df, glueContext, "merged_dyf")

s3output = glueContext.getSink(
    path=args['output_path'],
    connection_type="s3",
    updateBehavior="UPDATE_IN_DATABASE",
    partitionKeys=[],
    compression="snappy",
    enableUpdateCatalog=True,
    transformation_ctx="s3output"
)
s3output.setCatalogInfo(
    catalogDatabase=args['database'],
    catalogTableName="merged_data"
)
s3output.setFormat("glueparquet")
s3output.writeFrame(merged_dyf)

job.commit()