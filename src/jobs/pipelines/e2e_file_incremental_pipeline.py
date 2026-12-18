#
# Copyright IBM Corp. 2026 - 2026
# SPDX-License-Identifier: Apache-2.0
#

from medallion import (
    read_config,
    connect_to_spark,
    list_databases,
    file_incremental_loading_bronze,
    incremental_silver_process,
    incremental_gold_process,
)


def main():

    spark = None

    try:

        config_data = read_config()

        default_catalog = config_data["medallion"]["default_catalog"]

        spark = connect_to_spark(
            config_data, "Medallion Gold Incremental Processing", default_catalog
        )

        list_databases(spark)

        file_incremental_loading_bronze(spark, config_data)

        incremental_silver_process(spark, config_data, default_catalog)

        incremental_gold_process(spark, config_data, default_catalog)

    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()


# from medallion import (
#     read_config,
#     connect_to_spark,
#     list_databases,
#     kafka_send_to_topic,
#     kafka_stream_to_bronze,
#     silver_processing_incremental,
#     gold_processing_incremental
# )


# def main():
#     try:

#         config_data = read_config()

#         default_catalog = config_data["default_catalog"]

#         spark = connect_to_spark(
#             config_data, "Medallion Initial Loading", default_catalog
#         )

#         list_databases(spark)

#         kafka_send_to_topic(spark, config_data)

#         kafka_stream_to_bronze(spark, config_data)

#         silver_processing_incremental(spark, config_data)

#         gold_processing_incremental(spark, config_data)

#         print("Incremental Processing Completed")

#     finally:
#         spark.stop()


# if __name__ == "__main__":
#     main()
