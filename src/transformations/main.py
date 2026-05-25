import sys

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from helpers.backfill import build_backfill, get_date_chunks
from helpers.incremental import (
    build_order_cdc_raw,
    build_payment_cdc_raw,
    build_order_driven_join,
    build_payment_driven_join
)

CATALOG = "main"
SCHEMA = "default"
DB = f"{CATALOG}.{SCHEMA}"
FINAL_TARGET = f"{DB}.poc3_final_orders_payment_demo2"
ORDERS_TABLE = f"{DB}.poc3_orders_src"
PAYMENTS_TABLE = f"{DB}.poc3_payments_src"

RUN_MODE = spark.conf.get("pipeline.run_mode", "BACKFILL").strip().upper()
BACKFILL_START_DATE = spark.conf.get("pipeline.backfill_start_date", "2026-05-08")
BACKFILL_END_DATE = spark.conf.get("pipeline.backfill_end_date", "2026-05-10")

#Possible Values ALL or N
BACKFILL_MODE = spark.conf.get("pipeline.backfill_mode", "ALL").strip().upper()

#For Demo using 1 Day, depending on the data volume, please adjust to 14, 30 etc
BACKFILL_CHUNK_DAYS = int(spark.conf.get("pipeline.backfill_chunk_days", "1"))

ORDERS_CDF_START_VERSION = spark.conf.get("pipeline.orders_cdf_start_version", "").strip()
PAYMENTS_CDF_START_VERSION = spark.conf.get("pipeline.payments_cdf_start_version", "").strip()

dp.create_streaming_table(
    name=FINAL_TARGET,
    comment="Backfill with append_flow, then incremental with Auto CDC SCD1"
)

if RUN_MODE == "BACKFILL":
    if BACKFILL_MODE == "ALL":
        FLOW_NAME = f"backfill_{BACKFILL_START_DATE}_to_{BACKFILL_END_DATE}".replace("-", "_")

        @dp.append_flow(name=FLOW_NAME, target=FINAL_TARGET, once=True)
        def backfill_all():
            return build_backfill(spark, DB, BACKFILL_START_DATE, BACKFILL_END_DATE, ORDERS_TABLE, PAYMENTS_TABLE)

    elif BACKFILL_MODE == "N":
        date_chunks = get_date_chunks(BACKFILL_START_DATE, BACKFILL_END_DATE, BACKFILL_CHUNK_DAYS)

        for chunk_start, chunk_end in date_chunks:
            FLOW_NAME = f"backfill_{chunk_start}_to_{chunk_end}".replace("-", "_")

            def make_flow(flow_name, s, e):
                @dp.append_flow(name=flow_name, target=FINAL_TARGET, once=True)
                def _flow():
                    return build_backfill(spark, DB, s, e, ORDERS_TABLE, PAYMENTS_TABLE)
                return _flow

            make_flow(FLOW_NAME, chunk_start, chunk_end)

elif RUN_MODE == "INCREMENTAL":

    @dp.temporary_view(name="order_cdc_raw")
    def order_cdc_raw():
        return build_order_cdc_raw(spark, DB, ORDERS_TABLE, ORDERS_CDF_START_VERSION)

    @dp.temporary_view(name="payment_cdc_raw")
    def payment_cdc_raw():
        return build_payment_cdc_raw(spark, DB, PAYMENTS_TABLE, PAYMENTS_CDF_START_VERSION)

    @dp.temporary_view(name="order_driven_joined_cdc")
    def order_driven_joined_cdc():
        left_df = spark.readStream.table("order_cdc_raw")
        return build_order_driven_join(spark, DB, left_df)

    @dp.temporary_view(name="payment_driven_joined_cdc")
    def payment_driven_joined_cdc():
        right_df = spark.readStream.table("payment_cdc_raw")
        return build_payment_driven_join(spark, DB, right_df)

    @dp.temporary_view(name="final_incremental_cdc_source")
    def final_incremental_cdc_source():
        return spark.readStream.table("order_driven_joined_cdc").unionByName(
            spark.readStream.table("payment_driven_joined_cdc")
        )

    dp.create_auto_cdc_flow(
        name="final_incremental",
        target=FINAL_TARGET,
        source="final_incremental_cdc_source",
        keys=["order_id", "order_date"],
        sequence_by=F.struct(F.col("last_event_ts")),
        stored_as_scd_type=1,
        ignore_null_updates=True
    )

else:
    raise ValueError(f"Unsupported demo.run_mode={RUN_MODE}. Use BACKFILL or INCREMENTAL.")

