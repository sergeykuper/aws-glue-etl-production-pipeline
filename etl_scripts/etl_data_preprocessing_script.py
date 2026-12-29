"""
ETL Job: Data Preprocessing
Flattens nested JSON structures (customer_details, offers) from raw customer data,
cleans invalid values, and outputs preprocessed parquet to S3.
"""

import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.context import SparkContext
from pyspark.sql.types import ArrayType, StructType, StructField, StringType, IntegerType
from pyspark.sql.functions import from_json, col, filter, when, to_date, translate


# Parameterizing job name, database name and output path to make the script easy reusable in different environments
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

# Read raw data from catalog
dyf = glueContext.create_dynamic_frame.from_catalog(
    database = args['database'], 
    table_name='raw_data'
)
df = dyf.toDF()

# Define schema for nested customer_details JSON
customer_schema = ArrayType(StructType([
    StructField("First_Name", StringType(), True),
    StructField("Last_Name", StringType(), True),
    StructField("DOB", StringType(), True),
    StructField("Country", StringType(), True)
]))

# Parse and flatten customer_details (single-element array to struct to columns)
df = df.withColumn('customer_details', from_json(col('customer_details'), customer_schema)[0])
df = df.select('*', 'customer_details.*').drop('customer_details')

# Define schema for nested offers JSON array
offers_schema = ArrayType(StructType([
    StructField("offer_id", IntegerType(), True),
    StructField("amount", IntegerType(), True),
    StructField("response", StringType(), True)
]))

# Parse offers, filter for accepted offer only, and flatten with prefix
df = df.withColumn('offers', from_json(col('offers'), offers_schema))
df = df.withColumn(
    'accepted_offer', 
    filter(col('offers'), lambda x: x.response == 'Accepted')[0]
).drop('offers')

offer_fields = [
    col(f"accepted_offer.{field.name}").alias(f"offers_{field.name}") 
    for field in df.schema['accepted_offer'].dataType
]
df = df.select('*', *offer_fields).drop('accepted_offer')

# Clean double-quoted numeric values
df = df.withColumn('variable_02', translate(col('variable_02'), '"', '').cast('double'))

# Replace invalid dates (0001-01-01) with NULL and convert to date type
df = df.withColumn('application_date',
    when(col('application_date') == '0001-01-01', None)
    .otherwise(to_date(col('application_date'), 'yyyy-MM-dd'))
)

# Convert back to DynamicFrame and write to S3 as parquet
dyf_output = DynamicFrame.fromDF(df, glueContext, "dyf_output")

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
    catalogDatabase=args["database"], 
    catalogTableName="data_preprocessed"
)
s3output.setFormat("glueparquet")
s3output.writeFrame(dyf_output)

job.commit()