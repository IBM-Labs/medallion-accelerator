# Medallion Architecture Accelerator

## Table of Contents

[Disclaimers](#disclaimers)

[Prerequisites](#prerequisites)

[Medallion Accelerator Installation](#medallion-accelerator-installation)

[Storage Configuration](#storage-configuration)

[Watsonx.data Configuration](#watsonxdata-configuration)

[Environment Variables](#environment-variables)

[Medallion Example Dataset](#medallion-example-dataset)

[Initial Data Loading with the Project UI](#initial-data-loading-with-the-project-ui)

[Installation for CLI](#installation-for-cli)

[Initial Data Loading with CLI](#initial-data-loading-with-cli)

[Incremental Data Loading with CLI](#incremental-data-loading-with-cli)


## Disclaimers
  - Changes to the CFPB datasets in September 2026 have remove the narrative information in the dataset.  Datasets downloaded following this time will not include the data needed for the Insights processing and visualization.
  - All code in the architecture are intended as a "reference implementation".  Specific production implementations will require additional implementation strategies.
  - Use of Minio as storage is for eductional purposes for the on-prem solution.  Actual production would require production level object storage.  
  - All code is provided "as is".
  - The accelerator has been tested against IBM Cloudpak for Data 5.4.0.  IBM Cloudpak for Data prior to 5.3.0 may have issues with S3 storage.  This limition impacts Data Access Service (DAS) with Spark on S3-compatible storages:
    - https://www.ibm.com/docs/en/watsonxdata/standard/2.2.x?topic=overview-known-issues-limitations#Knwnissulimit2__known_issue35456


## Prerequisites

The accelerator requires the following prerequisites:

- An instance of watsonx.data is required. 
    - IBM Software Hub with watsonx.data can be used. 
    - IBM Cloud with an instance of watsonx.data can be used.
- A Presto Engine must be created and attached to a catalog, these instructions use "wx-medallion"
- A Spark Engine must be created and attached to a catalog, these instructions use "spark35"
- S3 buckets or Cloud Object Service (COS) is required for storing source data and watsonx.data tables.
- Optional: IBM Knowledge Catalog if this part of the accelerator is to be used.
- Optional: A Kafka instance if this part of the accelerator is to be used.  This can be a generic Apache Kafka instance, Confluent Kafka or an instance of Event Streams on IBM Cloud.

The accerator assumes the Presto and Spark engines connected to a catalog and storage similar to the following:

![Infrastructure Manager](images/InfrastructureManager.png "Infrastructure Manager")


## Medallion Accelerator Installation

1.  Create a working directory for the accelerator

1.  The accelerator can be installed by cloning the accelerator repository or unzipping a specific release archive

    a.  Clone the repository for the latest release

    ```
    git clone https://github.com/IBM-Labs/medallion-accelerator.git
    ```

    b.  Create a directory for the accelerator and copy the archive into the directory, then unzip the archive

    ```
    $ unzip MedallionAccelerator_1.0.0.zip 
    ```
1. Accelerator contents (simplified)

    ```
    |____LICENSE
    |____README.md
    |____docs
    | |____medallion
    | | |____README.md
    | |____agents
    | | |____connect-watsonxdata-mcp-to-orchestrate.md
    |____data
    | |____synthetic-complaints
    | | |____complaints.csv.zip
    | | |____sample_100_rows.csv
    | | |____incremental
    | | | |____complaints_2026-12-05.csv
    | | | |____complaints_2026-12-10.csv
    | | | |____complaints_2026-12-04.csv
    | | | |____complaints_2026-12-06.csv
    | | | |____complaints_2026-12-07.csv
    | | | |____complaints_2026-12-03.csv
    | | | |____complaints_2026-12-02.csv
    | | | |____complaints_2026-12-01.csv
    | | | |____complaints_2026-12-09.csv
    | | | |____complaints_2026-12-08.csv
    |____src
    | |____jobs
    | | |____env.sh
    | | |____pipelines
    | | | |____config.py
    | | | |____gold_incremental_pipeline.py
    | | | |____gold_pipeline.py
    | | | |____silver_incremental_pipeline.py
    | | | |____medallion.py
    | | | |____silver_pipeline.py
    | | | |____file_to_bronze_incremental_pipeline.py
    | | | |____e2e_pipeline.py
    | | | |____e2e_file_incremental_pipeline.py
    | | | |____validate_config.py
    | | | |____bronze_pipeline.py
    | | |____cli
    | | | |____e2e_file_incremental_pipeline.sh
    | | | |____util
    | | | | |____submit_job_software.sh
    | | | | |____submit_job.sh
    | | | | |____submit_job_saas.sh
    | | | |____get_application.sh
    | | | |____bronze_pipeline.sh
    | | | |____get_logs.sh
    | | | |____get_token.sh
    | | | |____gold_pipeline.sh
    | | | |____gold_incremental_pipeline.sh
    | | | |____silver_incremental_pipeline.sh
    | | | |____validate_configuration.sh
    | | | |____file_to_bronze_incremental_pipeline.sh
    | | | |____silver_pipeline.sh
    | | | |____e2e_pipeline.sh
    ```



## Storage Configuration

A storage location is required for staging the csv file for the dataset loading.  This can be S3 storage or ADLS. There are several options for S3 storage.  Amazon AWS and Cloud Object storage have been tested and will provide very good performance.  This has been tested with Azure ADLS storage as well.

There are 2 general option for storage selection, set STORAGE_TYPE to "s3" or "adls" (default: s3).  SOURCE_CSV sets the location of the csv file to be loaded.

- STORAGE_TYPE=s3
- SOURCE_CSV=cfpb/complaints.csv

Make a note of the following values for the storage, they will be needed for the environment varialble setup.  S3 storage is configured the using the following variables.  Some defaults have been set for illustration purposes.

- S3_ACCESS_KEY=
- S3_SECRET_KEY=
- S3_BUCKET_NAME=wx-medallion
- S3_SOURCE_BUCKET=wx-medallion-src
- S3_ENDPOINT=https://s3.us-east-1.amazonaws.com

ADLS storage is configured the using the following variables.  Some defaults have been set for illustration purposes.

- ADLS_STORAGE_ACCOUNT=
- ADLS_ACCOUNT_KEY=
- ADLS_CONTAINER=wx-medallion
- ADLS_SOURCE_CONTAINER=wx-medallion-src


This documentation will also show how to expose the Minio S3 compatible storage native to watsonx.data. 

Use the following instructions to expose the Minio service:

1.  Login to OCP using the Openshift console.

1.  Select the Cloud Pak for Data project using the selector, select Networking->Routes

    ![Openshift Routes](images/OpenShiftRoutes.png "Openshift Routes")
   
1.  Click on the **Create Route** button.

    a. Enter **minio-console** in the route name.

    b. Leave the hostname and path as default values.

    c. Select **ibm-lh-lakehouse-minio-svc** from the Service selector.

    d. Select 9001 from the target port selector.

    e. Check the **Secure Route** checkbox.

    f. Select Edge from TLS Termination selector.

    g. Select None from Insecure Traffic selector.

    h. Scroll down and click on **Create**

    ![Openshift Minio Route](images/OpenshiftMinioRoute.png "Openshift Minio Route")

1.  Click on the link in the Location field.  Record this address for later use.


    ![Minio Login](images/MinioLogin.png "Minio Login")


1.  Select Workload -> Secrets in the OCP console.

    ![Minio Console](images/MinioConsole.png "Minio Console")

1.  Find the ibm-lh-minio-secret secret.
   
    a. Copy the LH_S3_ACCESS_KEY into the Username

    b. Copy the LH_S3_SECRET_KEY into the Password

    c. Record the username and password for later use.

    d. Click on Login

1.  Click on **Create Bucket** on the console and create a new bucket named **medallion-src**.  This will be used to store the dataset for uploading to the medallion architecture.

## Watsonx.data Configuration

The environment variable will require information from the watsonx.data configuration.

1.  The WXD_USERNAME will be the same as used to log into Cloud Pak for Data.

1.  Generate an API Key.  This value will be used for the WXD_API_KEY.

    a. Log in to your IBM Cloud Pak for Data web console.
    
    b. Click on your user avatar located in the top-right toolbar.
    
    c. Select Profile and settings.
    
    d. Click on API key, then select Generate new key.
    
    e. Click Generate. 
    
    f. Copy and securely save the key

1.  Find the URL for Cloud Pak for Data.  This will be the URL used to log in.  This will be saved as the BASE_URL:

    ```
    Example:
    BASE_URL=cpd-cpd.apps.wx-data-dev.ibm-cpd-partnerships.com
    ```

1.  Find the engine ID and the volume name for the spark volume.  In the Infrastructure manager, click on the spark engine.  Copy the `Engine ID` and the `Volume name`.

    ![Spark Engine](images/SparkEngine.png "Spark Engine")

    ```
    Example:
    ENGINE_ID=spark619
    SPARK_VOLUME="cpd::spark01-volume1"
    ```

1.  Set the APPLICATION_VOLUME to the Application volume created earlier.

    ```
    Example:
    APPLICATION_VOLUME="cpd::applications"
    ```

1.  Find and record the instance ID.  Click on the instance details at the bottom left of the Infrastructure manager screen:

    ![Instance Details](images/InstanceDetails.png "Instance Details")

    ```
    Example:
    INSTANCE_ID=1788371601764706
    ```

1.  The medallion section of the environment variables contains the catalog and schemas.  The catalog must exist and is part of the infrastructure.  In this case "wx-medallion".  The schemas will be created automatically if they do not exist.


## Environment Variables

The medallion accelerator is driven by environment variables.  Edit the env.sh in the working directory and update the values with the collected information.  Kafka information will only be needed if Kafka is being used for incremental updates.  The CATALOG_NAME and CONNECTION_NAME are default values and are not used unless the update is being made to the IBM Knowledge Catalog.

```
BASE_URL=cpd-cpd.apps.wx-data-dev.ibm-cpd-partnerships.com
ENGINE_ID=spark619
INSTANCE_ID=1788371601764706
SPARK_VOLUME="spark01-volume1"
APPLICATION_VOLUME="cpd::applications"

# ── Spark ────────────────────────────────────────────────────────────────────
APP_ENV=onprem
WXD_USERNAME=cpadmin
WXD_API_KEY=
AE_SPARK_EXECUTOR_COUNT=2
SPARK_DRIVER_CORES=2
SPARK_DRIVER_MEMORY=16G
SPARK_EXECUTOR_CORES=2
SPARK_EXECUTOR_MEMORY=16G

# ── Storage ───────────────────────────────────────────────────────────────────
# Set STORAGE_TYPE to "s3" or "adls" (default: s3)
STORAGE_TYPE=s3
SOURCE_CSV=cfpb/complaints.csv
SOURCE_INCREMENTAL=cfpb/incremental

# ── S3 credentials (used when STORAGE_TYPE=s3) ───────────────────────────────
S3_BUCKET_NAME=wx-medallion
S3_SOURCE_BUCKET=wx-medallion-src
S3_ACCESS_KEY=
S3_SECRET_KEY=
S3_ENDPOINT=https://s3.us-east-1.amazonaws.com

# ── ADLS credentials (used when STORAGE_TYPE=adls) ───────────────────────────
#ADLS_STORAGE_ACCOUNT=
#ADLS_ACCOUNT_KEY=
#ADLS_CONTAINER=wx-medallion
#ADLS_SOURCE_CONTAINER=wx-medallion-src

# ── Medallion ─────────────────────────────────────────────────────────────────
MEDALLION_DEFAULT_CATALOG=wx_medallion
MEDALLION_BRONZE_SCHEMA=cfpb_bronze
MEDALLION_SILVER_SCHEMA=cfpb_silver
MEDALLION_GOLD_SCHEMA=cfpb_gold
```

### General

| Variable | Required | Default | Description |
|---|---|---|---|
| `BASE_URL` | **Yes** | - | This is the base URL for CPD example: cpd-cpd.apps.example.com |
| `ENGINE_ID` | **Yes** | - | Engine ID for the Spark Engine |
| `INSTANCE_ID` | **Yes** | - | Instance ID of the watsonx instance |
| `SPARK_VOLUME` | **Yes** | - | Volume name of the spark volume |
| `APPLICATION_VOLUME` | **Yes** | - | Volume name of the volume containing application files |

### Spark

| Variable | Required | Default | Description |
|---|---|---|---|
| `APP_ENV` | **Yes** | `onprem` | Runtime environment (`onprem` or `cloud`) |
| `WXD_USERNAME` | **Yes** | — | watsonx.data username |
| `WXD_API_KEY` | **Yes** | — | watsonx.data API key |
| `AE_SPARK_EXECUTOR_COUNT` | No | 1 | Number of executors for the spark job |
| `SPARK_DRIVER_CORES` | No | 1 | Number of cores for the spark driver |
| `SPARK_DRIVER_MEMORY` | No | 4G | Memory allocation for the spark driver |
| `SPARK_EXECUTOR_CORES` | No | 1 | Number of cores for the spark executor |
| `SPARK_EXECUTOR_MEMORY` | No | 4G | Memory allocation for the spark executor |


## Storage

| Variable | Required | Default | Description |
|---|---|---|---|
| `STORAGE_TYPE` | **Yes** | `s3` | Storage backend. Must be `s3` or `adls` |
| `SOURCE_CSV` | **Yes** | `cfpb/complaints.csv` | Path within the source bucket to the initial-load CSV file |
| `SOURCE_INCREMENTAL` | **Yes** | `cfpb/incremental` | Path within the source bucket for incremental CSV files |

### S3 — required when `STORAGE_TYPE=s3`

| Variable | Required | Default | Description |
|---|---|---|---|
| `S3_BUCKET_NAME` | **Yes**|  | S3 bucket used for medallion table storage |
| `S3_SOURCE_BUCKET` | **Yes** |  | S3 bucket containing the source CSV and application files |
| `S3_ACCESS_KEY` | **Yes** | — | AWS / S3-compatible access key ID |
| `S3_SECRET_KEY` | **Yes** | — | AWS / S3-compatible secret access key |
| `S3_ENDPOINT` | **Yes** |  | S3 endpoint URL. Override for S3-compatible stores (e.g. MinIO, IBM COS) |

### ADLS — required when `STORAGE_TYPE=adls`

| Variable | Required | Default | Description |
|---|---|---|---|
| `ADLS_STORAGE_ACCOUNT` | **Yes** | — | Azure Data Lake Storage Gen2 storage account name |
| `ADLS_ACCOUNT_KEY` | **Yes** | — | Account key for the ADLS storage account |
| `ADLS_CONTAINER` |**Yes** | `wx-medallion` | ADLS container used for medallion table storage |
| `ADLS_SOURCE_CONTAINER` | **Yes** | `wx-medallion-src` | ADLS container containing the source CSV and application files |


### Medallion

| Variable | Required | Default | Description |
|---|---|---|---|
| `MEDALLION_DEFAULT_CATALOG` | No | `wx_medallion` | Default Hive/Iceberg catalog |
| `MEDALLION_BRONZE_SCHEMA` | No | `cfpb_bronze` | Bronze layer schema name |
| `MEDALLION_SILVER_SCHEMA` | No | `cfpb_silver` | Silver layer schema name |
| `MEDALLION_GOLD_SCHEMA` | No | `cfpb_gold` | Gold layer schema name |


## Medallion Example Dataset

The dataset in use by the Medallion Accelerator is Consumer Complaint Database from the Consumer Financial Protection Bureau.  This dataset was chosen since it has roughly 15 million records in the downloadable form and has an API for extracting updates.  This provides a reasonable amount of records for the lakehouse and a path for demonstrating incremental updates.

Example datasets are provided in the repository.  

| Dataset | Location | Description |
|---|---|---|
| `complaints.csv.zip` | data/synthetic_complaints | 100000 example complaints, must be unzipped before stored in the bucket |
| `sample_100_rows.csv` | data/synthetic_complaints | small subset of complaints for quick testing |
| `complaints_2026-12-01.csv` | data/synthetic_complaints/incremental | daily set of complaints for incremental loading |
| `complaints_2026-12-02.csv` | data/synthetic_complaints/incremental | daily set of complaints for incremental loading |
| `complaints_2026-12-03.csv` | data/synthetic_complaints/incremental | daily set of complaints for incremental loading |
| `complaints_2026-12-04.csv` | data/synthetic_complaints/incremental | daily set of complaints for incremental loading |
| `complaints_2026-12-05.csv` | data/synthetic_complaints/incremental | daily set of complaints for incremental loading |
| `complaints_2026-12-06.csv` | data/synthetic_complaints/incremental | daily set of complaints for incremental loading |
| `complaints_2026-12-07.csv` | data/synthetic_complaints/incremental | daily set of complaints for incremental loading |
| `complaints_2026-12-08.csv` | data/synthetic_complaints/incremental | daily set of complaints for incremental loading |
| `complaints_2026-12-09.csv` | data/synthetic_complaints/incremental | daily set of complaints for incremental loading |
| `complaints_2026-12-10.csv` | data/synthetic_complaints/incremental | daily set of complaints for incremental loading |


The S3_SOURCE_BUCKET environment variable contains the bucket name for the source data for use with the Medallion Accelerator.

SOURCE_CSV contains the path in the source bucket to the main csv to import.   This file will be used by the job in the initial loading.

SOURCE_INCREMENTAL contains the path in the source bucket to use for incremental file loading.  There are two options, if the file name is specified in the
SOURCE_INCREMENTAL environment variable, the single file will be loaded.   If the file name is not included (`cfpb/incremental`), then all files in the directory will be loaded.



### Synthetic test data

A synthetic dataset with the same layout is included in this repository in [data/synthetic-complaints](../../data/synthetic-complaints/README.md).  It has 100,000 generated records (44 MB), uses invented company names and contains no real data.

1. Unzip **data/synthetic-complaints/complaints.csv.zip** to **complaints.csv**.

2. Upload the complaints.csv to the source bucket.  Recommendation is to store it in a folder named cfpb, which matches the default SOURCE_CSV=cfpb/complaints.csv.

3. For incremental loading, upload the csv files of [data/synthetic-complaints/incremental](../../data/synthetic-complaints/incremental/README.md) to the folder of the source bucket that SOURCE_INCREMENTAL names (default cfpb/incremental).  These are ten small files with the synthetic records of 2026-12-01 to 2026-12-10, one file per day.

## Initial Data Loading with the Project UI

1.  Create a new project.  Ensure you are using the watsonx.data context

    ![New Project](images/Project.png "New Project")

1.  Click on icon to upload asset files

    ![Upload asset](images/ProjectAddFiles.png "Upload asset")

1.  Select files from the src/jobs/pipelines directory and upload (max 10 at a time)

    ![Upload files](images/ProjectFileSelection.png "Upload files")

1.  Click on the “New Asset” button

    ![New Asset](images/ProjectNewAsset.png "New Asset")

1.  Select Data engineering and Analyze and process data

    ![Data Engineering](images/ProjectDataEng.png "Data Engineering")

1.  Enter a name for the Bronze pipeline spark job, ensure a spark engine is selected, then click on Select to choose a spark job file

    ![Job Name](images/ProjectJobName.png "Job Name")

1.  Select Data asset in the category, then click on bronze_pipeline.py from the Data assets then click on the Save button.

    ![Select Job](images/ProjectSelectJob.png "Select Job")

1.  Click on the Next button to get to the job configuration screen and paste in the environment variables.

    ![Environment Vars](images/ProjectEnv.png "Environment Vars")

1.  Scroll down and configure the hardware for the spark job 

    ![Hardware](images/ProjectHardware.png "Hardware")

1.  Scroll down to Dependencies, open the options and click the Select next to Py-files

    ![Pyfiles](images/ProjectPyfiles.png "Pyfiles")

1.  Select the config.py and medallion.py files from the Data asset, then click Save

    ![Select Pyfiles](images/ProjectSelectPyfiles.png "Select Pyfiles")

1.  The py-files are saved as part of the definition.  Click on Next.

1.	Unselect the Run after job creation, then click on Next

    ![Run Job](images/ProjectRunJob.png "Run Job")

1.	Click on Next 2 more times to finish the wizard.  Return to the Assets view to see the result

1.	Repeat steps 1-11 for silver_pipeline.py and gold_pipeline.py named “Silver Loading” and “Gold Loading” respectively.

1.	Return to the Assets view to see the result


## Installation for CLI

1.  Login to the IBM Cloud Pak for data console and change to the IBM Software Hub context:

    ![Software Hub](images/SoftwareHub.png "Software Hub")

1.  Open the dropdown menu from the top left corner of the page, then select `Storage volumes`

    ![Volumes](images/Volumes.png "Volumes")

1.  If a storage volume for applications does not exist, then create a new volume by clicking on the `New volume` button

1.  Complete the details for the new volume.  Storage class should be for file based storage. Click on Add when complete.

    ![New Volume](images/NewVolume.png "New Volume")

1.  Wait for the applications volume to initialize

    ![Applicatiom Volume](images/ApplicationVolume.png "Applicatiom Volume")

1.  Click on the applications volume, then select the `File browser` tab, hover over the "cpd::applications" and select "New folder" from the options.

1.  Create a new folder named "medallion", 

1.  Create a new folder named "pipeline" under the "medallion" folder, then click on the `Upload files` button

1.  Drag and drop or browse to the `medallion/pipeline` directory and select all files.

1.  Application files should appear in the applications volume

    ![Applicatiom Files](images/ApplicationFiles.png "Application Files")

1.  Make a note of the application volume.  In this example the application volume is "cpd::applications"

## Initial Data Loading with CLI

1.  Ensure the steps in [Installation for CLI](#installation-for-cli) have been completed.

1.  Copy the edited env.sh file to the src/jobs/cli directory then change directory to the src/jobs/cli directory.

1.  Additional debug information is logged when the environment variable PRINT_CONFIG=true

    ```
    export PRINT_CONFIG=true
    ```

1.  Execute the get_token.sh command.  Note:  This must be executed as “. ./get_token.sh”

    ```bash
    $ . ./get_token.sh 
    Bearer Token created successfully
    ```

1.  The bearer token is stored as an environment variable.  Execute the “. ./bronze_pipeline.sh” command

    ```bash
    $ . ./bronze_pipeline.sh 
    Bronze Loading Job created successfully
    ```

1.	Execute the “./get_appplication.sh” script

    ```bash
    $ ./get_application.sh

      "spark_application_name": "Medallion Initial Loading",
      "spark_version": "3.5",
      "start_time": "Sunday 13 September 2026 21:33:20.331+0000",
      "state": "RUNNING",
      "submission_time": "Sunday 13 September 2026 21:33:00.217+0000",
      "wxd_application_ui_endpoint": "https://cpd-cpd.apps.wx-data-dev.ibm-cpd-partnerships.com/lakehouse/api/v3/1788371601764706/spark_engines/spark619/applications/c5071b8e-9ee8-4154-b89b-5ffd21db32a2/ui"
    }
    ```

1.  Execute the . ./get_logs.sh application to review logs:

    ```bash
    $ . ./get_logs.sh

    Import the complaints table from s3a://wx-medallion-src/cfpb/complaints.csv

    SLF4J: Failed to load class "org.slf4j.impl.StaticLoggerBinder".
    SLF4J: Defaulting to no-operation (NOP) logger implementation
    SLF4J: See http://www.slf4j.org/codes.html#StaticLoggerBinder for further details.

    Import of wx_medallion.cfpb_bronze.complaints completed in 315.72166538238525 seconds

    Count of records in the wx_medallion.cfpb_bronze.complaints table
    +--------+
    |count(1)|
    +--------+
    |17631301|
    +--------+
    ```

1.	Run the “./get_application.sh” script until the state is “FINISHED”

    ```bash
    $ ./get_application.sh
    
      "id": "c5071b8e-9ee8-4154-b89b-5ffd21db32a2",
      "return_code": "0",
      "spark_application_id": "app-c5071b8e-9ee8-4154-b89b-5ffd21db32a2-1789335199603",
      "spark_application_name": "Medallion Initial Loading",
      "spark_version": "3.5",
      "start_time": "Sunday 13 September 2026 21:33:20.331+0000",
      "state": "FINISHED",
      "submission_time": "Sunday 13 September 2026 21:33:00.217+0000"
    }
    ```

1.	The get_logs.sh script will show a completion

    ```bash
    $ ./get_logs.sh 

    Count of records in the wx_medallion.cfpb_bronze.summary_by_year table
    +--------+
    |count(1)|
    +--------+
    |      16|
    +--------+

    Bronze Loading Completed
    ```

1.	Execute the “. ./silver_pipeline.sh” command

    ```bash
    $ . ./silver_pipeline.sh      
    Silver Loading Job created successfully
    ```

1.	Run the “. ./get_application.sh” script until the state is “FINISHED”

    ```bash
    $ . ./get_application.sh

      "return_code": "0",
      "spark_application_id": "app-fb4e9cdb-be98-4972-a73e-dba82cca9c59-1789336145320",
      "spark_application_name": "Medallion Initial Loading",
      "spark_version": "3.5",
      "start_time": "Sunday 13 September 2026 21:49:05.988+0000",
      "state": "FINISHED",
      "submission_time": "Sunday 13 September 2026 21:48:45.999+0000"
    }
    ```

1.	Execute the “. ./gold_pipeline.sh” command

    ```bash
    $ . ./gold_pipeline.sh
    Gold Loading Job created successfully
    ```

1.	Run the “. ./get_application.sh” script until the state is “FINISHED”

    ```bash
    $ . ./get_application.sh

      "return_code": "0",
      "spark_application_id": "app-fb4e9cdb-be98-4972-a73e-dba82cca9c59-1789336145320",
      "spark_application_name": "Medallion Initial Loading",
      "spark_version": "3.5",
      "start_time": "Sunday 13 September 2026 21:49:05.988+0000",
      "state": "FINISHED",
      "submission_time": "Sunday 13 September 2026 21:48:45.999+0000"
    }
    ```

1.  The e2e_pipeline.py script can be executed to complete all three steps using one command.

## Incremental Data Loading with CLI

1.  Ensure the steps in [Installation for CLI](#installation-for-cli) have been completed.

1.  Copy the edited env.sh file to the src/jobs/cli directory then change directory to the src/jobs/cli directory.

1.  Execute the get_token.sh command.  Note:  This must be executed as “. ./get_token.sh”

    ```bash
    $ . ./get_token.sh 
    Bearer Token created successfully
    ```

1. The bearer token is stored as an environment variable.  Execute the “. ./api_to_bronze_incremental_pipeline.sh” command

    ```bash
    $  . ./file_to_bronze_incremental_pipeline.sh
    File_to_bronze Incremental Pipeline Job created successfully
    ```

1.	Execute the “. ./get_application.sh” script

    ```bash
    $ . ./get_application.sh

    "spark_version": "3.5",
    "start_time": "Sunday 13 September 2026 21:33:20.331+0000",
    "state": "RUNNING",
    "submission_time": "Sunday 13 September 2026 21:33:00.217+0000",
    "wxd_application_ui_endpoint": "https://cpd-cpd.apps.wx-data-dev.ibm-cpd-partnerships.com/lakehouse/api/v3/1788371601764706/spark_engines/spark619/applications/c5071b8e-9ee8-4154-b89b-5ffd21db32a2/ui"
    }
    ```

1. Execute the . ./get_logs.sh application to review logs:

    ```bash
    ./get_logs.sh

    Import the complaints table from s3a://wx-medallion-src/cfpb_dev/incremental/complaints_2026-12-01.csv

    SLF4J: Failed to load class "org.slf4j.impl.StaticLoggerBinder".
    SLF4J: Defaulting to no-operation (NOP) logger implementation
    SLF4J: See http://www.slf4j.org/codes.html#StaticLoggerBinder for further details.

    Import of wx_medallion.cfpb_bronze.complaints completed in 9.61609435081482 seconds

    Count of records in the wx_medallion.cfpb_bronze.complaints table
    +--------+
    |count(1)|
    +--------+
    |  100069|
    +--------+

    Count of records in the wx_medallion.cfpb_bronze.company table
    +--------+
    |count(1)|
    +--------+
    |      17|
    +--------+

    ```

1.	Run the “. ./get_application.sh” script until the state is “FINISHED”

    ```bash
    % . ./get_application.sh

    "spark_version": "3.5",
    "start_time": "Sunday 13 September 2026 21:33:20.331+0000",
    "state": "FINISHED",
    "submission_time": "Sunday 13 September 2026 21:33:00.217+0000"
    }
    ```

1.	Execute the “. ./silver_incremental_pipeline.sh” command

    ```bash
    $ . ./silver_incremental_pipeline.sh
    Silver Incremental Loading Job created successfully
    ```

1.	Run the “. ./get_application.sh” script until the state is “FINISHED”

    ```bash
    $ . ./get_application.sh

    "spark_version": "3.5",
    "start_time": "Sunday 13 September 2026 21:49:05.988+0000",
    "state": "FINISHED",
    "submission_time": "Sunday 13 September 2026 21:48:45.999+0000"
    }
    ```

1.	Execute the “. ./gold_incremental_pipeline.sh” command

    ```bash
    $  . ./gold_incremental_pipeline.sh
    Gold Incremental Loading Job created successfully
    ```

1.	Run the “. ./get_application.sh” script until the state is “FINISHED”

    ```bash
    $ . ./get_application.sh

    "spark_version": "3.5",
    "start_time": "Sunday 13 September 2026 21:49:05.988+0000",
    "state": "FINISHED",
    "submission_time": "Sunday 13 September 2026 21:48:45.999+0000"
    }
    ```

1.  The e2e_file_incremental_pipeline.py script can be executed to complete all three steps using one command.


