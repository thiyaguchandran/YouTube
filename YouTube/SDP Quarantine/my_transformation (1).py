
# ============================================================
# SPARK DECLARATIVE PIPELINES
# Project: Retail Orders - Quarantine and Reprocessing
# Architecture:
# Bronze -> Quality Check -> Silver / Quarantine -> Gold
# ============================================================

from pyspark import pipelines as dp

from pyspark.sql.functions import (
    col,
    to_date,
    when,
    lit,
    concat_ws,
    sum as spark_sum,
    count,
    round as spark_round
)


# ============================================================
# DATA QUALITY RULES
# ============================================================

QUALITY_RULES = {
    "valid_order_id": "order_id IS NOT NULL",
    "valid_customer_id": "customer_id IS NOT NULL",
    "valid_order_date": "order_date IS NOT NULL",
    "valid_order_amount": "amount > 0",
    "valid_order_status": "status = 'Completed'"
}


# ============================================================
# BRONZE LAYER
# Read original source data
# ============================================================

@dp.materialized_view(
    name="bronze_orders_q",
    comment="Raw retail orders for quarantine demo"
)
def bronze_orders_q():

    return spark.read.table(
        "workspace.default.raw_orders_quarantine_source"
    )


# ============================================================
# QUALITY CHECK LAYER
# Validate records and identify invalid data
# ============================================================

@dp.materialized_view(
    name="orders_quality_checked_q",
    private=True,
    comment="Internal validation and quarantine classification"
)

@dp.expect_all(QUALITY_RULES)

def orders_quality_checked_q():

    df = (
        spark.read.table("bronze_orders_q")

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
    )

    # Identify the reason for rejection

    df = df.withColumn(
        "quarantine_reason",

        concat_ws(
            "; ",

            when(
                col("order_id").isNull(),
                lit("Missing or invalid order ID")
            ),

            when(
                col("customer_id").isNull(),
                lit("Missing customer ID")
            ),

            when(
                col("order_date").isNull(),
                lit("Missing or invalid order date")
            ),

            when(
                col("amount").isNull() | (col("amount") <= 0),
                lit("Invalid order amount")
            ),

            when(
                col("status").isNull()
                | (col("status") != "Completed"),
                lit("Invalid order status")
            )
        )
    )

    # Identify whether a record should be quarantined

    df = df.withColumn(
        "is_quarantined",

        ~(
            col("order_id").isNotNull()
            & col("customer_id").isNotNull()
            & col("order_date").isNotNull()
            & col("amount").isNotNull()
            & (col("amount") > 0)
            & (col("status") == "Completed")
        )
    )

    return df


# ============================================================
# SILVER LAYER
# Only valid records
# ============================================================

@dp.materialized_view(
    name="silver_orders_q",
    comment="Validated retail orders"
)

def silver_orders_q():

    return (
        spark.read.table("orders_quality_checked_q")

        .filter(
            col("is_quarantined") == False
        )

        .drop(
            "quarantine_reason",
            "is_quarantined"
        )
    )


# ============================================================
# QUARANTINE LAYER
# Only invalid records with rejection reasons
# ============================================================

@dp.materialized_view(
    name="quarantine_orders_q",
    comment="Invalid retail orders with rejection reasons"
)

def quarantine_orders_q():

    return (
        spark.read.table("orders_quality_checked_q")

        .filter(
            col("is_quarantined") == True
        )
    )


# ============================================================
# GOLD LAYER
# Daily sales summary using valid records
# ============================================================

@dp.materialized_view(
    name="gold_daily_sales_q",
    comment="Daily retail sales summary from valid orders"
)

def gold_daily_sales_q():

    return (
        spark.read.table("silver_orders_q")

        .groupBy("order_date")

        .agg(
            count("order_id").alias("total_orders"),

            spark_round(
                spark_sum("amount"), 2
            ).alias("total_sales")
        )
    )
