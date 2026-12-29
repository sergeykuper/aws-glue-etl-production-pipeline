
This process mimic routine tipycal ETL in my production processes, aim to get clean, preprocess and output production ready version for further analysis and modeling.
Our initial input will be client's dataset and supplemental file that should be merged to the dataset.
The dataset will be generated specifically for this repository using numpy random values.
The dataset will include JSON fields that should be flattened and processed with custom logic.
It also will have variety of non valid values, such as Null placeholders like "\\N" string, non valid dates like "0001-01-01", double quoted numeric values, as it often happens in the production environment, when external data comes from different ERP system outputs with their own native formatting.

We'll got through the next process.


1. Create Data Catalog DB wehere to we will add our tables

2. Create two Crawlers for main dataset and supplemental file which will process and add them to Data Catalog tables

3. Create two AWS Glue ETL jobs, one for each dataset, which will Flatten and preprocess JSON fields and clean non valid values.

4. Implement custom logic to JSON field with offers array that will keep only struct element where 'response' has 'Accepted' value.

4. Create transformation job that will merge these two dataset into one

5. Create one final job saving processed dataset as parquet to S3 backet and adding it to Data Catalog tables

6. Eventually we'll add CDK script for easy replication of workflow


## Creating Data Catalog DB

First we'll run our fake customer data script and create two datasets in csv format
random_data.ipynb
then we'll uploade it to our S3 location:


Since I'm running this script from Sagemaker I'll just run in the terminal 
```bash
python random_data.py -d s3://customer-data-etl-bucket/raw-data/data/  -s s3://customer-data-etl-bucket/raw-data/supplemental/
```
![alt 'creating db in Data Store'](img/P001_creating_data_store_db.JPG)


## Creating Crawlers


![alt 'creating data crawler 01'](img/P002_creating_data_crawler_s01.JPG)

Adding data source, for this example i'll keep on demand trigger, in production we can chose 'Crawl based on event' and trigger the crawler on S3 PUT event and SQS or set Scheduled trigger.
We want two separate crawlers for each of our files, assuming constant naming pattern I'll exclude anything starts with 'supplemental' substring to limit it to 'data*.csv' only.

our data source will be s3://customer-data-etl-bucket/raw-data/data/ having our data.csv file.

![alt 'creating data crawler 02'](img/P003_creating_data_crawler_s02.JPG)



For Output and scheduling I'll keep default configurations for schema changes (update in data catalog) and deleted objects (mark depricated)
I'll add 'raw_' prefix for better order, and chose our previously created 'cust_data_db' Database 

![alt 'crating data crawler 03a'](img/P004_creating_data_crawler_s03a.JPG)  

Crawler scheduled as noted above, will keep On demand for this demonstration, otherwise we could set run schedule here.

![alt 'crating data crawler 03b'](img/P005_creating_data_crawler_s03b.JPG)  

### Overview of data crawler setting

![alt 'crating data crawler 04'](img/P006_creating_data_crawler_s04.JPG)


Same way I'll create supplemental file crawler, only with data*.csv exclusion pattern, to take supplemental*.csv file only and separate S3 data source location: data source will be 
s3://customer-data-etl-bucket/raw-data/supplemental/

### Overview of supplemental crawler setting:

![alt 'supplemental crawler'](img/P007_creating_supplemental_crawler.JPG)

Now we can run both of our crawlers to test them and review inferred schemas.

### Reviewing tables

I'll review these table with the next actions:
- looking on actual data in Athena query, by running SELECT * FROM raw_data LIMIT 10 to verify actual data loads correctly.

![alt 'reviewing tables'](img/P008_reviewing_data_quality_athena.JPG)

- Check table definitions for correct column names and data types AWS Glue Data Catalog tables

![alt 'reviewing tables'](img/P009_reviewing_data_quality_catalog.JPG)

Here as expected we see all our issues we intentially created with our fake data creation, our nested JSON (customer_details, offers) detected as strings vs. structs.
We also see all our non valid values we created beforehand.
Next step is to deal with all them by runnig smart ETL job.

## ETL 

#### Data ETL
Archetecture:
* Input: raw_data table
* Transforms:
    * Flatten customer_details JSON → columns
    * Flatten/explode offers JSON array
    * Fix dates (0001-01-01 → NULL)
    * Convert quoted numerics ("0.1234" → 0.1234)
* Output: cleaned_data table

Glue script:
etl_scripts\etl_data_preprocessing_script.py


#### Supplemental ETL
* Input: raw_supplemental table
* Transforms:
    * Fix \\N → NULL
    * Data type conversions
* Output: cleaned_supplemental table

Glue script:
etl_scripts\etl_supplemental_preprocessing_script.py

Our pipeline will persist intermediate results, saving parquet output on S3 location, not just passing in-memory DataFrame, for further auditability, reprocessing, and debugging.
For large datasets in-memory intermediate steps could be consideration for speed and cost saving.

We'll upload our etl_scripts\etl_data_preprocessing_script.py via script editor.

![alt 'creating data etl'](img/P010_creating_data_etl.JPG)

![alt 'creating data etl'](img/P011_creating_data_etl.JPG)

The only change to default values is reduction of number of workers to 2, our data is small, default 10 is overkill.

![alt 'creating data etl'](img/P012_creating_data_etl.JPG)

Since we parametarized our variables under Advanced we add our parameters, with values, that can be updated if needed.
And tags for better tracking

![alt text](img/P013_creating_data_etl.JPG)


#### Merging ETL

Combines preprocessed customer data with supplemental dataset to create final production-ready output.

Architecture:
* Input: 
    * data_preprocessed table
    * supplemental_preprocessed table
* Transforms:
    * Left join on application_id (preserves all customer records)
    * Combines customer details with supplemental variables
* Output: merged_data table (parquet format on S3)

Glue script:
etl_scripts\etl_merge_data.py

Job creation follows the same process as previous ETL jobs - upload script via Script Editor, configure 2 workers, and add parameterized job arguments for database and output path flexibility.

Merging etl parameters and tags:

![alt text](img/P014_creating_merging_etl.JPG)

## Create AWS Glue Workflow  

Workflow:

Start → Crawlers → trigger_after_crawlers → ETLs → trigger_after_etls → Merge

In this step we'll bring everything together and build end-to-end workflow

![alt text](img/P015_workflow.JPG)

For this repo I'll use on-demand option, as an alternative I could use scheduled to specific time and reoccurancy or as Event such as S3 PUT event (most used in my actual practice) 

![alt text](img/P016_workflow_add_trigger.JPG)

We'll two triggers, that will watch crawlers and etls until they job complete to proceed to next node.

![alt text](img/P017_workflow_add_after_crawler_trigger.JPG)


#### Final workflow

![alt text](img/P018_workflow_final.JPG)


Next step we test-run our workflow and inspect results.

All etl jobs accomplished succesfully:

![alt text](img/P019_results.JPG)

Review our data transformed, cleaned and merged with AWS Athena.

![alt text](img/P020_results.JPG)

And on S3 bucket:

![alt text](img/P021_results.JPG)


## Optionial next step - CDK script

Now that we know everything runs smoothly with output as expected, optional next step is to create CDK script for infrastructure-as-code replication
 





