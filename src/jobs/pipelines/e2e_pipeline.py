#
# Copyright IBM Corp. 2026 - 2026
# SPDX-License-Identifier: Apache-2.0
#

from medallion import (
    read_config,
    connect_to_spark,
    list_databases,
    initial_loading_bronze,
    initial_loading_silver,
    initial_loading_gold,
)

import os


def main():

    spark = None

    try:

        config_data = read_config()

        default_catalog = config_data["medallion"]["default_catalog"]

        spark = connect_to_spark(
            config_data, "Medallion Initial Processing - All", default_catalog
        )

        list_databases(spark)

        initial_loading_bronze(spark, config_data, default_catalog)

        initial_loading_silver(spark, config_data, default_catalog)

        initial_loading_gold(spark, config_data, default_catalog)

        print("Initial Loading Completed")

    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()
