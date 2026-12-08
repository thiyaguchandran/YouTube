
# ============================================================
# SPARK DECLARATIVE PIPELINES
# Project: Retail Orders Processing
# Architecture: Bronze -> Silver -> Gold
# ============================================================

from pyspark import pipelines as dp

from pyspark.sql.functions import (
    col,
    to_date,
    sum as spark_sum,
    count,
    round as spark_round
)


# ============================================================
# BRONZE LAYER
# Read the original source data
# ============================================================

@dp.materialized_view(
    name="bronze_orders_sdp",
    comment="Raw retail orders data"
)
def bronze_orders():

    return spark.read.table(
        "workspace.default.raw_orders_source"
    )


# ============================================================
# SILVER LAYER
# Clean and validate the data
# ============================================================

@dp.materialized_view(
    name="silver_orders_sdp",
    comment="Cleaned and validated retail orders"
)

@dp.expect_or_drop(
    "valid_order_id",
    "order_id IS NOT NULL"
)

@dp.expect_or_drop(
    "valid_customer_id",
    "customer_id IS NOT NULL"
)

@dp.expect_or_drop(
    "valid_order_date",
    "order_date IS NOT NULL"
)

@dp.expect_or_drop(
    "valid_order_amount",
    "amount > 0"
)

def silver_orders():

    return (
        spark.read.table("bronze_orders_sdp")

        .withColumn(
            "order_id",
            col("order_id").cast("int")
        )

        .withColumn(
            "amount",
            col("amount").cast("double")
        )

        .withColumn(
            "order_date",
            to_date(col("order_date"))
        )

        .filter(
            col("status") == "Completed"
        )
    )


# ============================================================
# GOLD LAYER
# Create daily sales summary
# ============================================================

@dp.materialized_view(
    name="gold_daily_sales_sdp",
    comment="Daily retail sales summary"
)

def gold_daily_sales():

    return (
        spark.read.table("silver_orders_sdp")

        .groupBy("order_date")

        .agg(
            count("order_id").alias("total_orders"),

            spark_round(
                spark_sum("amount"), 2
            ).alias("total_sales")
        )
    )
