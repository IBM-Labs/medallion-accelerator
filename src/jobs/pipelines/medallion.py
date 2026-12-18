#
# Copyright IBM Corp. 2026 - 2026
# SPDX-License-Identifier: Apache-2.0
#

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import (
    lit,
    localtimestamp,
    to_json,
    struct,
    from_json,
    col,
    current_timestamp,
)
from pyspark.sql.streaming import StreamingQueryListener
from pathlib import Path
import base64
import os
import time
from datetime import datetime, date, timedelta, UTC
import urllib.error
import urllib.request
from typing import List


def read_config():

    import config

    source_bucket = config.storage["source_bucket"]
    source_csv = config.storage["source_csv"]
    source_incremental = config.storage["source_incremental"]
    storage_type = config.storage["type"]

    if storage_type == "adls":
        storage_account = config.storage["storage_account"]
        read_location = f"abfss://{source_bucket}@{storage_account}.dfs.core.windows.net/{source_csv}"
        read_location_incremental = f"abfss://{source_bucket}@{storage_account}.dfs.core.windows.net/{source_incremental}"
        spark_src_options = {
            f"spark.hadoop.fs.azure.account.key.{storage_account}.dfs.core.windows.net": config.storage[
                "account_key"
            ],
        }
    else:
        endpoint = config.storage["endpoint"]
        read_location = f"s3a://{source_bucket}/{source_csv}"
        read_location_incremental = f"s3a://{source_bucket}/{source_incremental}"
        spark_src_options = {
            f"spark.hadoop.fs.s3a.bucket.{source_bucket}.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            f"spark.hadoop.fs.s3a.bucket.{source_bucket}.endpoint": endpoint,
            f"spark.hadoop.fs.s3a.bucket.{source_bucket}.access.key": config.storage[
                "access_key"
            ],
            f"spark.hadoop.fs.s3a.bucket.{source_bucket}.secret.key": config.storage[
                "secret_key"
            ],
        }
    kafka_config = None
    if config.kafka:
        kafka_options = {
            "kafka.bootstrap.servers": config.kafka["bootstrap_servers"],
            "kafka.security.protocol": config.kafka["security_protocol"],
            "kafka.delivery.timeout.ms": 500000,
        }
        if config.kafka["security_protocol"] in ("SASL_SSL", "SASL_PLAINTEXT"):
            kafka_options["kafka.sasl.mechanism"] = config.kafka["sasl_mechanism"]
            kafka_options["kafka.sasl.jaas.config"] = config.kafka["sasl_jaas_config"]
        if config.kafka["security_protocol"] in ("SASL_SSL", "SSL"):
            if "ssl_ca_location" in config.kafka:
                kafka_options["kafka.ssl.ca.location"] = config.kafka["ssl_ca_location"]

        kafka_config = {
            **config.kafka,
            "kafka_options": kafka_options,
        }

    config_values = {
        "base_url": config.base_url,
        "spark": config.spark,
        "storage": {
            **config.storage,
            "read_location": read_location,
            "read_location_incremental": read_location_incremental,
            "spark_src_options": spark_src_options,
        },
        "medallion": config.medallion,
        "catalog": config.catalog,
        "kafka": kafka_config,
    }

    return config_values


def connect_to_spark(config_data, app_name, default_catalog):

    spark_config = config_data["spark"]
    wxd_username = spark_config.get("username", "") or ""
    wxd_api_key = spark_config["api_key"]
    environment = spark_config["environment"]

    if environment in ("cloud", "saas"):
        wxd_hms_username = "ibmlhapikey"
        string_to_encode = f"ibmlhapikey:{wxd_api_key}"
        encoded_apikey = base64.b64encode(string_to_encode.encode("utf-8")).decode(
            "utf-8"
        )
        wxd_encoded_apikey = "Basic " + encoded_apikey
    else:
        # Set the username for the metastore (onprem)
        if not wxd_username.startswith("ibmlhapikey_"):
            wxd_hms_username = "ibmlhapikey_" + wxd_username
        else:
            wxd_hms_username = wxd_username

        string_to_encode = wxd_username + ":" + wxd_api_key
        encoded_apikey = base64.b64encode(string_to_encode.encode("utf-8")).decode(
            "utf-8"
        )
        wxd_encoded_apikey = "ZenApiKey " + encoded_apikey

    storage_type = config_data["storage"]["type"]

    spark_builder = (
        SparkSession.builder.appName(app_name)
        .enableHiveSupport()
        .config("spark.hive.metastore.client.plain.username", wxd_hms_username)
        .config("spark.hive.metastore.client.plain.password", wxd_api_key)
        .config("spark.hadoop.wxd.apikey", wxd_encoded_apikey)
        .config("spark.sql.defaultCatalog", default_catalog)
        .config("spark.ui.showConsoleProgress", "false")
    )

    if storage_type == "s3":
        spark_builder = spark_builder.config(
            "spark.hadoop.fs.s3a.path.style.access", "true"
        ).config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")

    # Add options for spark source bucket
    for key, value in config_data["storage"]["spark_src_options"].items():
        spark_builder = spark_builder.config(key, value)

    spark = spark_builder.getOrCreate()

    configure_storage(spark, config_data)

    if os.environ.get("PRINT_CONFIG", "").lower() == "true":
        print("\n--- Spark Configuration ---")
        sensitive_keywords = ("secret", "key", "password", "apikey", "token")
        for key, value in sorted(spark.sparkContext.getConf().getAll()):
            if any(keyword in key.lower() for keyword in sensitive_keywords):
                display_value = "********"
            else:
                display_value = value
            print(f"{key} = {display_value}")
        print("---------------------------\n")

    return spark


def configure_storage(spark, config_data):

    print("Configure the source storage location")

    storage_config = config_data["storage"]
    storage_type = storage_config["type"]
    hadoopConf = spark.sparkContext._jsc.hadoopConfiguration()

    if storage_type == "adls":
        storage_account = storage_config["storage_account"]
        hadoopConf.set(
            f"fs.azure.account.key.{storage_account}.dfs.core.windows.net",
            storage_config["account_key"],
        )
        # Prevent AbfsOutputStream from being closed prematurely during
        # Parquet writer finalisation on ADLS Gen2.
        hadoopConf.set("fs.azure.enable.flush", "false")
        hadoopConf.set("fs.azure.always.use.https", "true")
    else:
        source_bucket = storage_config["source_bucket"]
        source_url = storage_config["endpoint"]
        hadoopConf.set(f"fs.s3a.bucket.{source_bucket}.endpoint", source_url)
        hadoopConf.set(
            f"fs.s3a.bucket.{source_bucket}.access.key", storage_config["access_key"]
        )
        hadoopConf.set(
            f"fs.s3a.bucket.{source_bucket}.secret.key", storage_config["secret_key"]
        )
        hadoopConf.set(
            f"spark.hadoop.fs.s3a.bucket.{source_bucket}.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        hadoopConf.set("fs.s3a.path.style.access", "true")
        hadoopConf.set("fs.s3a.connection.ssl.enabled", "false")

    return hadoopConf


def create_schema(
    spark, bucket_name, catalog, schema, storage_type="s3", storage_account=None
):
    print(f"Create the {schema} schema in catalog {catalog}")
    if storage_type == "adls":
        location = (
            f"abfss://{bucket_name}@{storage_account}.dfs.core.windows.net/{schema}"
        )
    else:
        location = f"s3a://{bucket_name}/{schema}"
    sql_query = (
        f"""CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} LOCATION '{location}'"""
    )
    print(sql_query)
    spark.sql(sql_query)
    print()


def list_databases(spark):
    print("Display the schemas in the default catalog")
    # list the database in the default schema
    spark.sql("show databases").show()


def drop_table(spark, table_name):

    # Define the company table
    drop_table_sql = f"""DROP TABLE IF EXISTS {table_name}"""

    # Create the company table
    spark.sql(drop_table_sql)


def get_complaint_schema():

    complaint_schema = StructType(
        [
            StructField("date_received", StringType(), True),
            StructField("product", StringType(), True),
            StructField("sub_product", StringType(), True),
            StructField("issue", StringType(), True),
            StructField("sub_issue", StringType(), True),
            StructField("complaint_what_happened", StringType(), True),
            StructField("company_public_response", StringType(), True),
            StructField("company", StringType(), True),
            StructField("state", StringType(), True),
            StructField("zip_code", StringType(), True),
            StructField("tags", StringType(), True),
            StructField("submitted_via", StringType(), True),
            StructField("date_sent_to_company", StringType(), True),
            StructField("company_response", StringType(), True),
            StructField("timely", StringType(), True),
            StructField("complaint_id", StringType(), True),
        ]
    )

    return complaint_schema


def ingest_complaint_data(spark, bronze_table, table_format, read_location, append):

    complaint_schema = get_complaint_schema()

    print(f"Import the complaints table from {read_location}\n")

    start_time = time.time()

    # Create the table explicitly before writing — avoids the Delta
    # BestEffortStagedTable/null-schema NPE that occurs when using
    # the DataFrameWriterV2 .createOrReplace() path against a Hive metastore.
    if not append:
        drop_table(spark, bronze_table)
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {bronze_table} (
        date_received STRING,
        product STRING,
        sub_product STRING,
        issue STRING,
        sub_issue STRING,
        complaint_what_happened STRING,
        company_public_response STRING,
        company STRING,
        state STRING,
        zip_code STRING,
        tags STRING,
        submitted_via STRING,
        date_sent_to_company STRING,
        company_response STRING,
        timely STRING,
        complaint_id STRING,
        data_source STRING,
        creation_time TIMESTAMP)
        USING {table_format}""")

    # Read by header name so column order in the CSV doesn't matter.
    raw_df = spark.read.csv(
        read_location,
        header=True,
        multiLine=True,
        escape='"',
        inferSchema=False,
    )

    # Map CSV headers → schema field names; fill missing columns (e.g. the
    # narrative column) with NULL so the schema is always satisfied.
    schema_to_csv_map = {
        "date_received": "Date received",
        "product": "Product",
        "sub_product": "Sub-product",
        "issue": "Issue",
        "sub_issue": "Sub-issue",
        "complaint_what_happened": "Consumer complaint narrative",
        "company_public_response": "Company public response",
        "company": "Company",
        "state": "State",
        "zip_code": "ZIP code",
        "tags": "Tags",
        "submitted_via": "Submitted via",
        "date_sent_to_company": "Date sent to company",
        "company_response": "Company response to consumer",
        "timely": "Timely response?",
        "complaint_id": "Complaint ID",
    }

    select_exprs = []
    for field in complaint_schema.fields:
        csv_header = schema_to_csv_map.get(field.name)
        if csv_header and csv_header in raw_df.columns:
            select_exprs.append(
                col(f"`{csv_header}`").cast(field.dataType).alias(field.name)
            )
        else:
            select_exprs.append(lit(None).cast(field.dataType).alias(field.name))
    raw_df = raw_df.select(*select_exprs)

    raw_df.withColumn("data_source", lit("csv")).withColumn(
        "creation_time", current_timestamp()
    ).createOrReplaceTempView("_bronze_stage")

    if append:
        spark.sql(f"INSERT INTO TABLE {bronze_table} SELECT * FROM _bronze_stage")
    else:
        spark.sql(f"INSERT OVERWRITE TABLE {bronze_table} SELECT * FROM _bronze_stage")

    end_time = time.time()

    duration = end_time - start_time

    print(f"\nImport of {bronze_table} completed in {duration} seconds\n")


def retrieve_record_count(spark, table_name):

    print(f"Count of records in the {table_name} table")
    spark.sql(f"select count(1) from {table_name}").show()


def create_company_table(spark, company_table, table_format, source_table):

    drop_table(spark, company_table)

    # Define the company table
    company_table_create = f"""CREATE TABLE IF NOT EXISTS {company_table} (
    company STRING)
    USING {table_format}
    """

    # Create the company table
    spark.sql(company_table_create)

    # Create a select for the unique companyies
    company_sql = f"""SELECT DISTINCT company FROM {source_table}"""

    # Overwrite records in the company table
    spark.sql(company_sql).createOrReplaceTempView("_company_stage")
    spark.sql(f"INSERT OVERWRITE TABLE {company_table} SELECT * FROM _company_stage")


def create_state_summary_table(
    spark, summary_by_state_table, table_format, source_table
):

    drop_table(spark, summary_by_state_table)

    # Define the state summary table
    summary_by_state_table_create = f"""CREATE TABLE IF NOT EXISTS {summary_by_state_table} (
    state STRING,
    count INTEGER)
    USING {table_format}
    """

    # Create the company table
    spark.sql(summary_by_state_table_create)

    # Create a select for the unique companyies
    summary_sql = f"""SELECT
    state, COUNT(1) as count
    FROM
    {source_table}
    GROUP BY
    state
    ORDER BY
        count DESC"""

    # Overwrite records in the state summary table
    spark.sql(summary_sql).createOrReplaceTempView("_state_stage")
    spark.sql(
        f"INSERT OVERWRITE TABLE {summary_by_state_table} SELECT * FROM _state_stage"
    )


def create_summary_by_year_table(
    spark, summary_by_year_table, level, table_format, source_table
):

    drop_table(spark, summary_by_year_table)

    # Define the year summary table
    summary_by_year_table_create = f"""CREATE TABLE {summary_by_year_table} (
    year STRING,
    count INTEGER)
    USING {table_format}
    """

    # Create the company table
    spark.sql(summary_by_year_table_create)

    select_year = "complaint_year"

    if level == "bronze":
        select_year = "year(date(date_received)) complaint_year"

    # Create a select for the unique companyies
    summary_sql = f"""SELECT
    {select_year}, count(1) count
    FROM
    {source_table}
    GROUP BY 
    complaint_year
    ORDER BY 
    complaint_year DESC"""

    # Overwrite records in the year summary table
    spark.sql(summary_sql).createOrReplaceTempView("_year_stage")
    spark.sql(
        f"INSERT OVERWRITE TABLE {summary_by_year_table} SELECT * FROM _year_stage"
    )


def create_silver_table(spark, silver_table, table_format):

    print(f"Create the table {silver_table} if it does not exist")

    sql_silver_table_create = f"""CREATE TABLE IF NOT EXISTS {silver_table} (
    complaint_year STRING,
    date_received DATE,
    product STRING,
    sub_product STRING,
    issue STRING,
    sub_issue STRING,
    complaint_what_happened STRING,
    company_public_response STRING,
    company STRING,
    state STRING,
    zip_code STRING,
    tags STRING,
    submitted_via STRING,
    date_sent_to_company DATE,
    company_response STRING,
    timely STRING,
    complaint_id STRING,
    data_source STRING,
    creation_time TIMESTAMP)
    USING {table_format}
    PARTITIONED BY (complaint_year)
    """

    spark.sql(sql_silver_table_create)


def promote_to_silver(spark, bronze_table, silver_table):

    # Create a select query to gather records for loading by year
    sql_query = f"""SELECT year(date(date_received)) complaint_year, count(1) count 
    FROM {bronze_table}
    WHERE 
    CAST(date_received AS DATE) IS NOT NULL AND
    (CAST(date_received AS DATE) IS NOT NULL OR date_sent_to_company IS NULL)
    GROUP BY complaint_year
    ORDER BY complaint_year ASC"""

    # Create a list of objects containing year and count
    list_of_rows = [row.asDict() for row in spark.sql(sql_query).collect()]

    # Print a count of records by year
    print("Year" + "\t" + "Count")
    print("----" + "\t" + "-----")
    for record in list_of_rows:
        print(str(record["complaint_year"]) + "\t" + str(record["count"]))

    # Create a template SQL to promote records to silver
    silver_promotion_sql = """SELECT year(date(date_received)) as complaint_year, CAST(date_received AS DATE), product, sub_product, issue, sub_issue, complaint_what_happened, 
    company_public_response, company, state, zip_code, tags, submitted_via, CAST(date_sent_to_company AS DATE), company_response, timely,
    complaint_id, data_source, creation_time FROM {bronze_table} 
    WHERE 
    year(date(date_received)) = '{insert_year}' AND
    CAST(date_received AS DATE) IS NOT NULL AND
    (CAST(date_received AS DATE) IS NOT NULL OR date_sent_to_company IS NULL)
    ORDER BY CAST(date_received AS DATE)"""

    # For each year process the rows from bronze to silver
    for record in list_of_rows:

        print("Processing records for year: " + str(record["complaint_year"]))

        # Configure the table and ingest year
        template_values = {
            "bronze_table": bronze_table,
            "insert_year": str(record["complaint_year"]),
        }
        # Append records to the silver level table
        spark.sql(
            silver_promotion_sql.format(**template_values)
        ).createOrReplaceTempView("_silver_stage")
        spark.sql(f"INSERT INTO {silver_table} SELECT * FROM _silver_stage")

    print()
    print("Completed")


def create_gold_table(spark, gold_table, table_format):

    print(f"Create the table {gold_table} if it does not exist")

    sql_gold_table_create = f"""CREATE TABLE IF NOT EXISTS {gold_table} (
    complaint_year STRING,
    date_received DATE,
    product STRING,
    sub_product STRING,
    issue STRING,
    sub_issue STRING,
    complaint_what_happened STRING,
    company_public_response STRING,
    company STRING,
    state STRING,
    zip_code STRING,
    tags STRING,
    submitted_via STRING,
    date_sent_to_company DATE,
    company_response STRING,
    timely STRING,
    complaint_id STRING,
    data_source STRING,
    creation_time TIMESTAMP)
    USING {table_format}
    PARTITIONED BY (complaint_year)
    """

    spark.sql(sql_gold_table_create)


def promote_to_gold(spark, silver_table, gold_table):

    # Create a select query to gather records for loading by year
    sql_query = f"""SELECT complaint_year, count(1) count 
    FROM {silver_table}
    GROUP BY complaint_year
    ORDER BY complaint_year ASC"""

    # Create a list of objects containing year and count
    list_of_rows = [row.asDict() for row in spark.sql(sql_query).collect()]

    # Print a count of records by year
    print("Year" + "\t" + "Count")
    print("----" + "\t" + "-----")
    for record in list_of_rows:
        print(str(record["complaint_year"]) + "\t" + str(record["count"]))

    gold_promotion_sql = """SELECT complaint_year, date_received, product, sub_product, issue, sub_issue, complaint_what_happened, 
    company_public_response, company, state, zip_code, tags, submitted_via, date_sent_to_company, company_response, timely,
    complaint_id, data_source, creation_time FROM {silver_table} 
    WHERE 
    complaint_year = '{insert_year}' 
    ORDER BY date_received"""

    # For each year process the rows from bronze to silver
    for record in list_of_rows:

        print("Processing records for year: " + str(record["complaint_year"]))

        # Configure the table and ingest year
        template_values = {
            "silver_table": silver_table,
            "insert_year": str(record["complaint_year"]),
        }
        # Append records to the gold level table
        spark.sql(gold_promotion_sql.format(**template_values)).createOrReplaceTempView(
            "_gold_stage"
        )
        spark.sql(f"INSERT INTO {gold_table} SELECT * FROM _gold_stage")

    print()
    print("Completed")


def get_query_start_date(spark, bronze_table):
    # Execute a query against the bronze table to find the latest date_received
    # Set the max_date_received to the latest date_received
    max_date = f"""
        SELECT CAST(MAX(to_date(date_received)) AS STRING) as max_date
        FROM {bronze_table}
    """
    list_of_rows = [row.asDict() for row in spark.sql(max_date).collect()]
    max_date_received = list_of_rows[0]["max_date"]

    # Convert the max_date_received string to a datetime object
    format_pattern = "%Y-%m-%d"
    datetime_query = datetime.strptime(max_date_received, format_pattern)
    # Add one day to the query date, need to query for the next day
    query_date = datetime_query + timedelta(days=1)

    return query_date


def download_csv_as_lines(
    url: str, max_retries: int = 5, backoff_factor: float = 2.0
) -> List[str]:
    """
    Downloads CSV data from the specified URL and decodes it into in-memory lines,
    without writing any temporary files to disk.

    Retries on HTTP 429 (Too Many Requests) using exponential backoff, honouring
    the Retry-After response header when present.

    Parameters:
        url (str): The URL of the CSV resource.
        max_retries (int): Maximum number of retry attempts on 429 responses.
        backoff_factor (float): Multiplier applied to the wait time between retries.

    Returns:
        List[str]: A list of raw CSV lines.
    """
    print("Initiating download from CFPB complaints API...")
    attempt = 0
    wait = 1.0
    while True:
        try:
            with urllib.request.urlopen(url, timeout=30) as response:
                if response.status != 200:
                    raise Exception(
                        f"HTTP Error: Received status code {response.status}"
                    )

                print("Successfully fetched API response. Decoding raw content...")
                csv_content = response.read().decode("utf-8")
                return csv_content.splitlines()
        except urllib.error.HTTPError as err:
            if err.code == 429 and attempt < max_retries:
                retry_after = err.headers.get("Retry-After")
                wait_time = float(retry_after) if retry_after else wait
                attempt += 1
                print(
                    f"Rate limited (429). Waiting {wait_time:.0f}s before retry {attempt}/{max_retries}..."
                )
                time.sleep(wait_time)
                wait *= backoff_factor
            else:
                print("An error occurred during CSV download: %s", err)
                raise
        except Exception as err:
            print("An error occurred during CSV download: %s", err)
            raise


def load_into_spark(url: str, spark: SparkSession):
    """ "
    Python's csv module handles quoted fields and embedded newlines, producing a
    list of Row objects that spark.createDataFrame() turns into a DataFrame directly.
    """
    # Define the user's exact requested complaint schema (StructType)
    complaint_schema = get_complaint_schema()

    # Dictionary mapping schema field names (snake_case) to CSV headers (with spaces/formatting)
    schema_to_csv_map = {
        "date_received": "Date received",
        "product": "Product",
        "sub_product": "Sub-product",
        "issue": "Issue",
        "sub_issue": "Sub-issue",
        "complaint_what_happened": "Consumer complaint narrative",
        "company_public_response": "Company public response",
        "company": "Company",
        "state": "State",
        "zip_code": "ZIP code",
        "tags": "Tags",
        "submitted_via": "Submitted via",
        "date_sent_to_company": "Date sent to company",
        "company_response": "Company response to consumer",
        "timely": "Timely response?",
        "complaint_id": "Complaint ID",
    }

    csv_lines = download_csv_as_lines(url)

    print("Converting in-memory CSV lines to a Spark RDD...")
    rdd = spark.sparkContext.parallelize(csv_lines)

    print("Loading RDD into raw DataFrame with name-based headers...")
    # First, read the raw CSV using Spark's default reader to preserve header-to-column alignment
    raw_df = spark.read.csv(rdd, header=True)

    print("Mapping raw columns to target StructType schema...")
    # Map raw CSV columns to the user's StructType fields.
    # If a field is missing in the source CSV (e.g., 'complaint_what_happened'), we create it as NULL.
    select_exprs = []
    for field in complaint_schema.fields:
        field_name = field.name
        csv_header = schema_to_csv_map.get(field_name)

        if csv_header in raw_df.columns:
            # Cast existing CSV columns to schema type and alias to the snake_case name
            select_exprs.append(
                col(f"`{csv_header}`").cast(field.dataType).alias(field_name)
            )
        else:
            # Handle missing fields (like complaint_what_happened) safely by populating with nulls
            select_exprs.append(lit(None).cast(field.dataType).alias(field_name))

    # Apply the selection to construct the schema-compliant DataFrame
    spark_df = raw_df.select(*select_exprs)

    print("Successfully constructed Spark DataFrame adhering to the custom schema.")

    return spark_df


def query_api_and_send_to_bronze(spark, config_data):

    cfpb_api_request_template = "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/?date_received_min={date_received_min}&date_received_max={date_received_max}&format=csv"

    medallion_config = config_data["medallion"]
    default_catalog = config_data["medallion"]["default_catalog"]
    bronze_schema = medallion_config["bronze_schema"]
    bronze_table = f"{default_catalog}.{bronze_schema}.complaints"
    table_format = medallion_config["table_format"]

    end_date = (datetime.now(UTC) - timedelta(days=1)).date()
    query_date = get_query_start_date(spark, bronze_table)

    print(
        f"API queries will be exectued for days between {query_date.date()} and {end_date}"
    )

    while True:

        # if the query date reaches today, then exit, the day needs to be complete before querying
        if query_date.date() >= end_date:
            break

        # Create a string for the query date
        query_date_string = query_date.strftime("%Y-%m-%d")
        query_date_string = f"{query_date:%Y-%m-%d}"

        print(f"Query date for API Call: {query_date_string}")

        # substitute date values
        cfpb_api_request = cfpb_api_request_template.replace(
            "{date_received_min}", query_date_string
        ).replace("{date_received_max}", query_date_string)

        df = load_into_spark(cfpb_api_request, spark)

        record_count = df.count()

        df.withColumn("data_source", lit("api")).withColumn(
            "creation_time", current_timestamp()
        ).writeTo(bronze_table).tableProperty("write.format.default", "parquet").using(
            table_format
        ).append()

        print(f"API query returned {record_count} records for {query_date_string}")
        print()

        # Move to the next date
        query_date = query_date + timedelta(days=1)

    print("Bronze Pipeline from API Completed")


def query_api_and_send_to_kafka(spark, config_data, query_date):

    cfpb_api_request_template = "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/?date_received_min={date_received_min}&date_received_max={date_received_max}&format=csv"

    end_date = (datetime.now(UTC) - timedelta(days=1)).date()

    kafka_conf = config_data["kafka"]
    topic = kafka_conf["topic"]

    # Configure Java KafkaProducer (pure Java, no Scala dependencies)
    jvm = spark._jvm
    props = jvm.java.util.Properties()
    props.put("bootstrap.servers", kafka_conf["bootstrap_servers"])
    props.put("security.protocol", kafka_conf["security_protocol"])
    props.put(
        "key.serializer",
        "org.apache.kafka.common.serialization.StringSerializer",
    )
    props.put(
        "value.serializer",
        "org.apache.kafka.common.serialization.StringSerializer",
    )
    props.put("max.block.ms", "20000")
    props.put("request.timeout.ms", "20000")
    props.put("delivery.timeout.ms", "45000")
    props.put("batch.size", "65536")
    props.put("linger.ms", "20")

    if kafka_conf["security_protocol"] in ("SASL_SSL", "SASL_PLAINTEXT"):
        props.put("sasl.mechanism", kafka_conf.get("sasl_mechanism", "PLAIN"))
        props.put("sasl.jaas.config", kafka_conf["sasl_jaas_config"])

    if kafka_conf["security_protocol"] in ("SASL_SSL", "SSL"):
        if kafka_conf.get("ssl_ca_cert"):
            props.put("ssl.truststore.type", "PEM")
            props.put("ssl.truststore.certificates", kafka_conf["ssl_ca_cert"])
        elif kafka_conf.get("ssl_ca_location"):
            props.put("ssl.truststore.type", "PEM")
            props.put("ssl.truststore.location", kafka_conf["ssl_ca_location"])

    producer = jvm.org.apache.kafka.clients.producer.KafkaProducer(props)

    print(
        f"API queries will be executed for days between {query_date.date()} and {end_date}"
    )

    try:
        while True:

            # if the query date reaches today, then exit, the day needs to be complete before querying
            if query_date.date() >= end_date:
                break

            # Create a string for the query date
            query_date_string = f"{query_date:%Y-%m-%d}"

            print(f"Query date for API Call: {query_date_string}")

            # substitute date values
            cfpb_api_request = cfpb_api_request_template.replace(
                "{date_received_min}", query_date_string
            ).replace("{date_received_max}", query_date_string)

            df = load_into_spark(cfpb_api_request, spark)

            record_count = df.count()

            print(f"API query returned {record_count} records for {query_date_string}")
            print()

            if record_count > 0:
                print(f"Sending {record_count} records to Kafka topic '{topic}'...")

                json_rows = df.select(to_json(struct("*")).alias("value")).collect()
                for idx, row in enumerate(json_rows):
                    record = jvm.org.apache.kafka.clients.producer.ProducerRecord(
                        topic, row["value"]
                    )
                    producer.send(record)
                    if (idx + 1) % 5000 == 0:
                        print(f"  Sent {idx + 1}/{record_count} records...")
                producer.flush()
                print(
                    f"Successfully sent {record_count} records to Kafka topic '{topic}'"
                )

            # Move to the next date
            query_date = query_date + timedelta(days=1)
    finally:
        producer.close()


def load_streaming_monitor(spark):
    class KafkaSinkMonitor(StreamingQueryListener):
        def onQueryStarted(self, event):
            print(f"Query started: {event.id}")

        def onQueryProgress(self, event):
            # Extract the number of rows written to the Kafka sink
            num_sent = event.progress.sink.numOutputRows
            query_name = event.progress.name
            print(
                f"Query [{query_name}]: Sent {num_sent} records to the lakehouse in this batch."
            )

        def onQueryTerminated(self, event):
            print(f"Query terminated: {event.id}")

    spark.streams.addListener(KafkaSinkMonitor())


def kafka_jaas_config(username: str, password: str) -> str:
    return (
        "org.apache.kafka.common.security.plain.PlainLoginModule required "
        f'username="{username}" password="{password}";'
    )


def configure_spark_read_stream(spark, config_data):

    kafka_options = config_data["kafka"]["kafka_options"]

    kafka_stream_df = (
        spark.readStream.format("kafka")
        .option("subscribe", config_data["kafka"]["topic"])
        .options(**kafka_options)
        .option("failOnDataLoss", "false")
        .option("startingOffsets", "earliest")
        .load()
    )

    return kafka_stream_df


def stream_to_bronze_table(
    bronze_table, table_format, kafka_stream_df, complaint_schema
):

    script_dir = Path(__file__).parent.resolve()

    string_df = kafka_stream_df.selectExpr("CAST(value AS STRING) as json_payload")

    parsed_df = (
        string_df.withColumn("data", from_json(col("json_payload"), complaint_schema))
        .select("data.*")
        .withColumn("data_source", lit("kafka"))
        .withColumn("creation_time", localtimestamp())
    )

    query = (
        parsed_df.writeStream.format(table_format)
        .outputMode("append")
        .option("checkpointLocation", f"{script_dir}/checkpoint_read")
        .trigger(availableNow=True)
        .toTable(bronze_table)
    )

    query.awaitTermination()


def show_creation_times(spark, table_name):

    print(f"Show creation timestamps in table: {table_name}")

    sql_table = f"""SELECT DISTINCT(creation_time) FROM {table_name} ORDER BY creation_time DESC"""
    spark.sql(sql_table).show(truncate=False)


def show_missing_timestamps(spark, base_table_name, target_table_name):

    print(
        f"Show creation timestamps in table {base_table_name} that do not exist in {target_table_name}"
    )

    sql_missing_timestamps = f"""SELECT DISTINCT(creation_time) FROM {base_table_name} b
        WHERE NOT EXISTS 
        (SELECT DISTINCT(creation_time) FROM {target_table_name} s WHERE b.creation_time = s.creation_time)
        ORDER BY creation_time DESC"""

    spark.sql(sql_missing_timestamps).show(truncate=False)


def merge_to_silver(spark, bronze_table, silver_table):

    sql_merge = f"""
    MERGE INTO {silver_table} AS target
    USING (
    SELECT *
    FROM (
        SELECT *,
            ROW_NUMBER() OVER (
                PARTITION BY complaint_id
                ORDER BY creation_time DESC
            ) as rn
        FROM {bronze_table} B WHERE NOT EXISTS
            (SELECT 1 FROM {silver_table} S WHERE S.complaint_id = B.complaint_id
                AND S.creation_time >= B.creation_time)
    )
    WHERE rn = 1
    ) AS source
    ON target.complaint_id = source.complaint_id
    WHEN MATCHED AND source.creation_time > target.creation_time THEN
    UPDATE SET 
        target.date_received = CAST(source.date_received AS DATE), 
        target.product = source.product, 
        target.sub_product = source.sub_product, 
        target.issue = source.issue,
        target.sub_issue = source.sub_issue, 
        target.complaint_what_happened = source.complaint_what_happened, 
        target.company_public_response = source.company_public_response,
        target.company = source.company, 
        target.state = source.state, 
        target.zip_code = source.zip_code, 
        target.tags = source.tags, 
        target.submitted_via = source.submitted_via, 
        target.date_sent_to_company = CAST(source.date_sent_to_company AS DATE),
        target.company_response = source.company_response, 
        target.timely = source.timely, 
        target.data_source = source.data_source, 
        target.creation_time = source.creation_time
    WHEN NOT MATCHED THEN
    INSERT (complaint_year, date_received, product, sub_product, 
                issue, sub_issue, complaint_what_happened, company_public_response, 
                company, state, zip_code, tags, 
                submitted_via, date_sent_to_company,
                company_response, timely, complaint_id,
                data_source, creation_time) 
    VALUES  (year(date(date_received)), CAST(date_received AS DATE), source.product, source.sub_product, 
                source.issue, source.sub_issue, source.complaint_what_happened, source.company_public_response,
                source.company, source.state, source.zip_code, source.tags,
                source.submitted_via, CAST(date_sent_to_company AS DATE),
                source.company_response, source.timely, source.complaint_id,
                source.data_source, source.creation_time)"""

    spark.sql(sql_merge).show()


def merge_to_gold(spark, silver_table, gold_table):

    sql_merge = f"""
    MERGE INTO {gold_table} AS target
    USING (
    SELECT *
    FROM (
        SELECT *,
            ROW_NUMBER() OVER (
                PARTITION BY complaint_id
                ORDER BY creation_time DESC
            ) as rn
        FROM {silver_table} B WHERE NOT EXISTS
            (SELECT 1 FROM {gold_table} S WHERE S.complaint_id = B.complaint_id
                AND S.creation_time >= B.creation_time)
    )
    WHERE rn = 1
    ) AS source
    ON target.complaint_id = source.complaint_id
    WHEN MATCHED AND source.creation_time > target.creation_time THEN
    UPDATE SET 
        target.date_received = CAST(source.date_received AS DATE), 
        target.product = source.product, 
        target.sub_product = source.sub_product, 
        target.issue = source.issue,
        target.sub_issue = source.sub_issue, 
        target.complaint_what_happened = source.complaint_what_happened, 
        target.company_public_response = source.company_public_response,
        target.company = source.company, 
        target.state = source.state, 
        target.zip_code = source.zip_code, 
        target.tags = source.tags, 
        target.submitted_via = source.submitted_via, 
        target.date_sent_to_company = CAST(source.date_sent_to_company AS DATE),
        target.company_response = source.company_response, 
        target.timely = source.timely, 
        target.data_source = source.data_source, 
        target.creation_time = source.creation_time
    WHEN NOT MATCHED THEN
    INSERT (complaint_year, date_received, product, sub_product, 
                issue, sub_issue, complaint_what_happened, company_public_response, 
                company, state, zip_code, tags, 
                submitted_via, date_sent_to_company,
                company_response, timely, complaint_id,
                data_source, creation_time) 
    VALUES  (year(date(date_received)), CAST(date_received AS DATE), source.product, source.sub_product, 
                source.issue, source.sub_issue, source.complaint_what_happened, source.company_public_response,
                source.company, source.state, source.zip_code, source.tags,
                source.submitted_via, CAST(date_sent_to_company AS DATE),
                source.company_response, source.timely, source.complaint_id,
                source.data_source, source.creation_time)"""

    spark.sql(sql_merge).show()


def create_dimensional_tables(
    spark, default_catalog, table_format, level, target_schema, source_table
):

    company_table = f"{default_catalog}.{target_schema}.company"
    summary_by_state_table = f"{default_catalog}.{target_schema}.summary_by_state"
    summary_by_year_table = f"{default_catalog}.{target_schema}.summary_by_year"

    create_company_table(spark, company_table, table_format, source_table)

    retrieve_record_count(spark, company_table)

    create_state_summary_table(
        spark, summary_by_state_table, table_format, source_table
    )

    retrieve_record_count(spark, summary_by_state_table)

    create_summary_by_year_table(
        spark, summary_by_year_table, level, table_format, source_table
    )

    retrieve_record_count(spark, summary_by_year_table)


def initial_loading_bronze(spark, config_data, default_catalog):

    storage_config = config_data["storage"]
    medallion_config = config_data["medallion"]
    bucket_name = storage_config["bucket_name"]
    bronze_schema = medallion_config["bronze_schema"]
    read_location = storage_config["read_location"]
    table_format = medallion_config["table_format"]
    storage_type = storage_config["type"]
    storage_account = storage_config.get("storage_account")

    bronze_table = f"{default_catalog}.{bronze_schema}.complaints"

    create_schema(
        spark,
        bucket_name,
        default_catalog,
        bronze_schema,
        storage_type,
        storage_account,
    )

    ingest_complaint_data(spark, bronze_table, table_format, read_location, False)

    retrieve_record_count(spark, bronze_table)

    create_dimensional_tables(
        spark, default_catalog, table_format, "bronze", bronze_schema, bronze_table
    )

    print("Bronze Pipeline Completed")


def file_incremental_loading_bronze(spark, config_data, default_catalog):

    storage_config = config_data["storage"]
    medallion_config = config_data["medallion"]
    bucket_name = storage_config["bucket_name"]
    bronze_schema = medallion_config["bronze_schema"]
    read_location = storage_config["read_location_incremental"]
    table_format = medallion_config["table_format"]
    storage_type = storage_config["type"]
    storage_account = storage_config.get("storage_account")

    bronze_table = f"{default_catalog}.{bronze_schema}.complaints"

    create_schema(
        spark,
        bucket_name,
        default_catalog,
        bronze_schema,
        storage_type,
        storage_account,
    )

    ingest_complaint_data(spark, bronze_table, table_format, read_location, True)

    retrieve_record_count(spark, bronze_table)

    create_dimensional_tables(
        spark, default_catalog, table_format, "bronze", bronze_schema, bronze_table
    )

    print("Bronze Incremental Pipeline Completed")


def initial_loading_silver(spark, config_data, default_catalog):

    storage_config = config_data["storage"]
    medallion_config = config_data["medallion"]
    bucket_name = storage_config["bucket_name"]
    bronze_schema = medallion_config["bronze_schema"]
    silver_schema = medallion_config["silver_schema"]
    table_format = medallion_config["table_format"]
    storage_type = storage_config["type"]
    storage_account = storage_config.get("storage_account")

    bronze_table = f"{default_catalog}.{bronze_schema}.complaints"
    silver_table = f"{default_catalog}.{silver_schema}.complaints"

    create_schema(
        spark,
        bucket_name,
        default_catalog,
        silver_schema,
        storage_type,
        storage_account,
    )

    drop_table(spark, silver_table)

    create_silver_table(spark, silver_table, table_format)

    promote_to_silver(spark, bronze_table, silver_table)

    retrieve_record_count(spark, silver_table)

    create_dimensional_tables(
        spark, default_catalog, table_format, "silver", silver_schema, silver_table
    )

    print("Silver Pipeline Completed")


def initial_loading_gold(spark, config_data, default_catalog):

    storage_config = config_data["storage"]
    medallion_config = config_data["medallion"]
    bucket_name = storage_config["bucket_name"]
    silver_schema = medallion_config["silver_schema"]
    gold_schema = medallion_config["gold_schema"]
    table_format = medallion_config["table_format"]
    storage_type = storage_config["type"]
    storage_account = storage_config.get("storage_account")

    silver_table = f"{default_catalog}.{silver_schema}.complaints"
    gold_table = f"{default_catalog}.{gold_schema}.complaints"

    create_schema(
        spark, bucket_name, default_catalog, gold_schema, storage_type, storage_account
    )

    drop_table(spark, gold_table)

    create_gold_table(spark, gold_table, table_format)

    promote_to_gold(spark, silver_table, gold_table)

    retrieve_record_count(spark, gold_table)

    create_dimensional_tables(
        spark, default_catalog, table_format, "gold", gold_schema, gold_table
    )

    print("Gold Pipeline Completed")


def api_to_bronze(spark, config_data, default_catalog):

    bronze_schema = config_data["medallion"]["bronze_schema"]

    bronze_table = f"{default_catalog}.{bronze_schema}.complaints"

    query_start_date = get_query_start_date(spark, bronze_table)

    query_api_and_send_to_bronze(spark, config_data)

    print("API Pipeline Completed")


def send_to_topic(spark, config_data, default_catalog):

    bronze_schema = config_data["medallion"]["bronze_schema"]

    bronze_table = f"{default_catalog}.{bronze_schema}.complaints"

    query_start_date = get_query_start_date(spark, bronze_table)

    query_api_and_send_to_kafka(spark, config_data, query_start_date)

    print("Kafka Pipeline Completed")


def stream_to_bronze(spark, config_data, default_catalog):

    bronze_schema = config_data["medallion"]["bronze_schema"]
    table_format = config_data["medallion"]["table_format"]
    bronze_table = f"{default_catalog}.{bronze_schema}.complaints"

    kafka_conf = config_data["kafka"]
    topic = kafka_conf["topic"]

    jvm = spark._jvm
    props = jvm.java.util.Properties()
    props.put("bootstrap.servers", kafka_conf["bootstrap_servers"])
    props.put("security.protocol", kafka_conf["security_protocol"])
    props.put(
        "key.deserializer",
        "org.apache.kafka.common.serialization.StringDeserializer",
    )
    props.put(
        "value.deserializer",
        "org.apache.kafka.common.serialization.StringDeserializer",
    )
    props.put("group.id", "medallion-bronze-consumer")
    props.put("auto.offset.reset", "earliest")
    props.put("enable.auto.commit", "true")
    props.put("max.poll.records", "10000")

    if kafka_conf["security_protocol"] in ("SASL_SSL", "SASL_PLAINTEXT"):
        props.put("sasl.mechanism", kafka_conf.get("sasl_mechanism", "PLAIN"))
        props.put("sasl.jaas.config", kafka_conf["sasl_jaas_config"])

    if kafka_conf["security_protocol"] in ("SASL_SSL", "SSL"):
        if kafka_conf.get("ssl_ca_cert"):
            props.put("ssl.truststore.type", "PEM")
            props.put("ssl.truststore.certificates", kafka_conf["ssl_ca_cert"])
        elif kafka_conf.get("ssl_ca_location"):
            props.put("ssl.truststore.type", "PEM")
            props.put("ssl.truststore.location", kafka_conf["ssl_ca_location"])

    consumer = jvm.org.apache.kafka.clients.consumer.KafkaConsumer(props)
    consumer.subscribe(jvm.java.util.Collections.singletonList(topic))

    print(f"Polling messages from Kafka topic '{topic}'...")

    duration = jvm.java.time.Duration.ofMillis(3000)
    records_list = []
    empty_polls = 0

    try:
        while empty_polls < 3:
            records = consumer.poll(duration)
            if records.isEmpty():
                empty_polls += 1
            else:
                empty_polls = 0
                it = records.iterator()
                while it.hasNext():
                    record = it.next()
                    records_list.append(record.value())
                print(f"  Fetched {len(records_list)} total records so far...")
    finally:
        consumer.close()

    print(f"Finished polling: retrieved {len(records_list)} records from Kafka.")

    if records_list:
        complaint_schema = get_complaint_schema()
        rdd = spark.sparkContext.parallelize(records_list)
        raw_df = spark.read.json(rdd, schema=complaint_schema)
        parsed_df = raw_df.withColumn("data_source", lit("kafka")).withColumn(
            "creation_time", current_timestamp()
        )
        parsed_df.writeTo(bronze_table).tableProperty(
            "write.format.default", "parquet"
        ).using(table_format).append()
        print(
            f"Appended {len(records_list)} records from Kafka topic '{topic}' to {bronze_table}"
        )
    else:
        print("No new records to append to bronze.")

    create_dimensional_tables(
        spark, default_catalog, table_format, "bronze", bronze_schema, bronze_table
    )

    print("Kafka Stream to Bronze Completed")


def incremental_silver_process(spark, config_data, default_catalog):

    medallion_config = config_data["medallion"]
    bronze_schema = medallion_config["bronze_schema"]
    silver_schema = medallion_config["silver_schema"]

    bronze_table = f"{default_catalog}.{bronze_schema}.complaints"
    silver_table = f"{default_catalog}.{silver_schema}.complaints"
    table_format = config_data["medallion"]["table_format"]

    # show_creation_times(spark, bronze_table)

    show_missing_timestamps(spark, bronze_table, silver_table)

    merge_to_silver(spark, bronze_table, silver_table)

    create_dimensional_tables(
        spark, default_catalog, table_format, "silver", silver_schema, silver_table
    )

    print("Silver Incremental Processing Completed")


def incremental_gold_process(spark, config_data, default_catalog):

    config_data = read_config()

    medallion_config = config_data["medallion"]
    silver_schema = medallion_config["silver_schema"]
    gold_schema = medallion_config["gold_schema"]

    silver_table = f"{default_catalog}.{silver_schema}.complaints"
    gold_table = f"{default_catalog}.{gold_schema}.complaints"
    table_format = config_data["medallion"]["table_format"]

    # show_creation_times(spark, silver_table)

    show_missing_timestamps(spark, silver_table, gold_table)

    merge_to_gold(spark, silver_table, gold_table)

    create_dimensional_tables(
        spark, default_catalog, table_format, "gold", gold_schema, gold_table
    )

    print("Gold Incremental Processing Completed")
