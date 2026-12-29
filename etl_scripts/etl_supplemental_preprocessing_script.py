"""
ETL Job: Supplemental Data Preprocessing
Cleans null placeholders (\\N) from supplemental dataset and outputs as parquet to S3.
"""

import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.context import SparkContext
from pyspark.sql.functions import when, col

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

# Read raw supplemental data from catalog
dyf = glueContext.create_dynamic_frame.from_catalog(
    database=args['database'],
    table_name='raw_supplemental'
)
df = dyf.toDF()

# Replace \\N null placeholder with actual NULL
df = df.withColumn('variable_05', 
    when(col('variable_05') == '\\\\N', None)
    .otherwise(col("variable_05").cast('string'))
)

# Convert back to DynamicFrame and write to S3 as parquet
output_dyf = DynamicFrame.fromDF(df, glueContext, "output_dyf")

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
    catalogTableName="supplemental_preprocessed"
)
s3output.setFormat("glueparquet")
s3output.writeFrame(output_dyf)

job.commit()
