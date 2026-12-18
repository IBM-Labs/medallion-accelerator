#
# Copyright IBM Corp. 2026 - 2026
# SPDX-License-Identifier: Apache-2.0
#

from medallion import (
    read_config,
    connect_to_spark,
    list_databases,
    incremental_gold_process,
)


def main():

    spark = None

    try:

        config_data = read_config()

        default_catalog = config_data["medallion"]["default_catalog"]

        spark = connect_to_spark(
            config_data, "Medallion Incremental Processing - Gold", default_catalog
        )

        list_databases(spark)

        incremental_gold_process(spark, config_data, default_catalog)

    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()
