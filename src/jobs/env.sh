# ──────────────────────────────────────────────────────────────────────────────
# IMPORTANT: Do NOT commit real credentials here.
# Copy this file to env.local.sh, fill in secrets there, and source that file.
# env.local.sh is listed in .gitignore and will not be tracked.
# ──────────────────────────────────────────────────────────────────────────────
BASE_URL=cpd-cpd.apps.example.com
ENGINE_ID=spark619
INSTANCE_ID=1788371601764706
SPARK_VOLUME="cpd::spark01-volume1"
APPLICATION_VOLUME="cpd::applications"

# ── Spark ────────────────────────────────────────────────────────────────────
# Set APP_ENV to "onprem" or "saas" (default: onprem)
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
SOURCE_INCREMENTAL=cfpb/incremental/complaints_2026-12-01.csv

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
MEDALLION_TABLE_FORMAT=iceberg
MEDALLION_DEFAULT_CATALOG=wx_medallion
MEDALLION_BRONZE_SCHEMA=cfpb_bronze
MEDALLION_SILVER_SCHEMA=cfpb_silver
MEDALLION_GOLD_SCHEMA=cfpb_gold

# ── Kafka (common) ────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS=kafka.confluent.svc.cluster.local:9071
KAFKA_TOPIC=medallion-topic
KAFKA_SECURITY_PROTOCOL=SASL_PLAINTEXT

# ── Kafka — SASL_SSL (default) ────────────────────────────────────────────────
KAFKA_SASL_USERNAME=username
KAFKA_SASL_PASSWORD=password

# ── Kafka — SSL (set KAFKA_SECURITY_PROTOCOL=SSL to use) ─────────────────────
KAFKA_SSL_CA_CERT=

# ── Catalog ───────────────────────────────────────────────────────────────────
CATALOG_NAME="Medallion Catalog"
CONNECTION_NAME=PrestoConnection
