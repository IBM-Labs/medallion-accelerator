# Medallion Architecture Accelerator for watsonx.data

This repo provides example Spark pipelines that show how a medallion architecture can be implemented on the watsonx.data platform.

![Medallion Overview](docs/medallion/images/MedallionOverview.png "Medallion Overview")

## Capturing, Refining, and Enriching Data using watsonx.data Spark

The Medallion Architecture defines a proven approach for data refinement and enrichment from Bronze to Silver to Gold in three stages: 

- **Capture** raw input data as Bronze Data
Bronze Spark pipeline example reading input data from S3 and capturing the raw unmodified data as Bronze Data in watsonx.data Iceberg tables.

- **Refine** from Bronze Data to Silver Data
Silver Spark pipeline example that reads and processes Bronze Data from and refines the data into Silver Data in watsonx.data Iceberg tables

-  **Enrich** from Silver Data to Gold Data
Gold Spark pipeline example that analyzes Silver Data to generate insights and writes Gold Data in the shape needed for use by an agent and enriched with the insights

You can deploy the Bronze, Silver, and Gold Spark pipelines from this repository as Spark Jobs in a watsonx.data project by creating a **Project**, creating a **Spark Job** in the project, and then uploading the respective Spark pipeline code as the Spark executable. You can then trigger job runs via the Jobs UI or schedule job runs to run regularly in certain intervals. In the Jobs UI you can then see the currently starting or running as well as the completed Spark job runs, and access the job run logs.

Alternatively, you can also use CLI Python scripts included in this repo from the Python environment on your laptop to iteratively develop and submit directly using watsonx.data Spark submit without having to go through the deployment through the project and Spark job in the project every time.

Once Gold Data starts materializing in Gold Data tables in watsonx.data Iceberg, it becomes known via the watsonx.data metadata service and can be queried via watsonx.data Presto using SQL or MCP APIs.

[Documentation for Medallion Architecture Setup and Operation](./docs/medallion/README.md)

## Gold Data for Agents

Agents need Gold Data to get accurate information to perform tasks or to answer user questions. watsonx.data provides an MCP Server for agents that they can connect to using Remote MCP from agent platforms and agentic development tools such as watsonx Orchestrate, IBM Bob, Claude, Adobe CX Co-Worker, etc.

To connect watsonx Orchestrate to the Gold Data tables on watsonx.data SaaS or Software, see [Connect the watsonx.data MCP server to watsonx Orchestrate](./docs/agents/connect-watsonxdata-mcp-to-orchestrate.md).


## Querying Data via SQL
 
To access data from your own application or dashboard such as IBM Cognos, Tableau, Power BI etc, you can use the watsonx.data Presto SQL API via a JDBC driver (tbd: Point to documentation).

## Publishing Metadata for broader use in an Enterprise

Gold Data as well as if needed Silver Data and Bronze Data can optionally be registered via metadata assets in watsonx.data Intelligence Knowledge Catalog, to make them known in an organization and to enable data scientists via the Knowledge Catalog UI or agents via the Knowledge Catalog MCP API to find rand use relevant data assets via the watsonx.data Presto SQL or MCP APIs. 

watsonx.data Intelligence can also analyze data quality, generate metadata enrichments, and set governance policies on data assets.

## Links

The links below contain documentation for the installation and configuration of the Medallion Accelerator as well as additional information and resources.

[Documentation for Medallion Architecture Setup and Operation](./docs/medallion/README.md)

[Connect the watsonx.data MCP server to watsonx Orchestrate](./docs/agents/connect-watsonxdata-mcp-to-orchestrate.md)