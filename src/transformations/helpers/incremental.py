
def build_order_cdc_raw(spark, catalog_database, table_name, start_version=""):
    reader = spark.readStream.option("readChangeFeed", "true")
    if start_version:
        reader = reader.option("startingVersion", start_version)
    return (
        reader.table(f"{catalog_database}.{table_name}")
        .where("_change_type != 'update_preimage'")
        .select("order_id", "order_date", "customer_id", "order_amount", "ts")
    )

def build_payment_cdc_raw(spark, catalog_database, table_name, start_version=""):
    reader = spark.readStream.option("readChangeFeed", "true")
    if start_version:
        reader = reader.option("startingVersion", start_version)
    return (
        reader.table(f"{catalog_database}.{table_name}")
        .where("_change_type != 'update_preimage'")
        .select("order_id", "payment_date", "payment_status", "ts")
    )

def build_order_driven_join(spark, DB, order_cdc_raw_df):
    from pyspark.sql import functions as F
    r = spark.read.table(f"{DB}.poc3_payments_src").alias("r")
    return (
        order_cdc_raw_df.alias("l")
        .join(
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
            F.col("l.ts").alias("last_event_ts"),
            F.lit("left").alias("emitted_by")
        )
    )

def build_payment_driven_join(spark, DB, payment_cdc_raw_df):
    from pyspark.sql import functions as F
    l = spark.read.table(f"{DB}.poc3_orders_src").alias("l")
    return (
        payment_cdc_raw_df.alias("r")
        .join(
            l,  
            (F.col("r.order_id") == F.col("l.order_id")) &
            (F.col("r.payment_date") == F.col("l.order_date")),
            how="left"
        )
        .select(
            #Coalesce is used bcoz destination will have these two columns for merging when data # arrives later
            F.coalesce(F.col("l.order_id"), F.col("r.order_id")).alias("order_id"),
            F.coalesce(F.col("l.order_date"), F.col("r.payment_date")).alias("order_date"),
            F.col("l.customer_id").alias("customer_id"),
            F.col("l.order_amount").alias("order_amount"),
            F.col("r.payment_date").alias("payment_date"),
            F.col("r.payment_status").alias("payment_status"),
            F.col("r.ts").alias("last_event_ts"),
            F.lit("right").alias("emitted_by")
        )
    )