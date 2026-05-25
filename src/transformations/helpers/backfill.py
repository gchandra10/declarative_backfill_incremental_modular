from datetime import date, timedelta

def get_date_chunks(start_date_str, end_date_str, chunk_days):
    start = date.fromisoformat(start_date_str)
    end = date.fromisoformat(end_date_str)
    lst_date_chunks = []
    current = start
    while current <= end:
        chunk_end = min(current + timedelta(days=chunk_days - 1), end)
        lst_date_chunks.append((str(current), str(chunk_end)))
        current = chunk_end + timedelta(days=1)
    return lst_date_chunks


def build_backfill(spark, DB, BACKFILL_START_DATE, BACKFILL_END_DATE, ORDERS_TABLE, PAYMENTS_TABLE):
    from pyspark.sql import functions as F

    left_df = (
        spark.read.table(f"{DB}.{ORDERS_TABLE}")
        .where(f"order_date >= DATE '{BACKFILL_START_DATE}' AND order_date <= DATE '{BACKFILL_END_DATE}'")
    )
    right_df = (
        spark.read.table(f"{DB}.{PAYMENTS_TABLE}")
        .where(f"payment_date >= DATE '{BACKFILL_START_DATE}' AND payment_date <= DATE '{BACKFILL_END_DATE}'")
    )

    l = left_df.alias("l")
    r = right_df.alias("r")

    return (
        l.join(
            r,
            (F.col("l.order_id") == F.col("r.order_id")) &
            (F.col("l.order_date") == F.col("r.payment_date")),
            how="left"
        )
        .select(
            F.col("l.order_id").alias("order_id"),
            F.col("l.order_date").alias("order_date"),
            F.col("l.customer_id").alias("customer_id"),
            F.col("l.order_amount").alias("order_amount"),
            F.col("r.payment_date").alias("payment_date"),
            F.col("r.payment_status").alias("payment_status"),
            F.coalesce(F.col("r.ts"), F.col("l.ts")).alias("last_event_ts"),
            F.lit("backfill").alias("emitted_by")
        )
    )