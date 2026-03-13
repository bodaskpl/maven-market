from pyspark.sql import DataFrame
from pyspark.sql.functions import col, sum, countDistinct, round

def build_kpi_daily_sales(df: DataFrame) -> DataFrame:
    """Calculates daily revenue, cost, profit, and profit margins."""
    return (
        df.groupBy("date")
        .agg(
            sum("sales_amount").alias("total_revenue"),
            sum("cost_amount").alias("total_cost"),
            sum("quantity").alias("total_units_sold")
        )
        .withColumn("total_profit", col("total_revenue") - col("total_cost"))
        .withColumn("profit_margin_pct",
                    round((col("total_profit") / col("total_revenue")) * 100, 2))
    )

def build_kpi_customer_performance(df: DataFrame) -> DataFrame:
    """Calculates customer spend, purchase frequency, and average order value."""
    return (
        df.groupBy("customer_id")
        .agg(
            sum("sales_amount").alias("total_spend"),
            sum("quantity").alias("total_items_purchased"),
            countDistinct("date").alias("purchase_days")
        )
        .withColumn("avg_order_value",
                    round(col("total_spend") / col("purchase_days"), 2))
    )

def build_kpi_product_performance(df: DataFrame) -> DataFrame:
    """Calculates product revenue, cost, profit, and profit margins."""
    return (
        df.groupBy("product_id")
        .agg(
            sum("sales_amount").alias("total_revenue"),
            sum("cost_amount").alias("total_cost"),
            sum("quantity").alias("total_units_sold")
        )
        .withColumn("total_profit", col("total_revenue") - col("total_cost"))
        .withColumn("profit_margin_pct",
                    round((col("total_profit") / col("total_revenue")) * 100, 2))
    )

def build_gold_sales_kpis(df: DataFrame) -> DataFrame:
    """Calculates baseline daily sales KPIs."""
    return (
        df.groupBy("date")
        .agg(
            sum("sales_amount").alias("total_sales"),
            sum("quantity").alias("total_quantity"),
            sum("cost_amount").alias("total_cost")
        )
    )