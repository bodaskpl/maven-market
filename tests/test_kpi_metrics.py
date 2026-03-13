import pytest
from tests.Maven_market.kpi_metrics import (
    build_kpi_daily_sales,
    build_kpi_customer_performance,
    build_kpi_product_performance,
    build_gold_sales_kpis
)

@pytest.fixture
def mock_fact_sales(spark):
    """Provides a standard set of mock sales data for KPI testing."""
    cols = ["date", "customer_id", "product_id", "sales_amount", "cost_amount", "quantity"]
    data = [
        # Day 1: Customer 1 buys Product 100
        ("2024-01-01", 1, 100, 100.0, 60.0, 2),
        # Day 1: Customer 2 buys Product 100
        ("2024-01-01", 2, 100, 50.0, 30.0, 1),
        # Day 2: Customer 1 buys Product 200
        ("2024-01-02", 1, 200, 200.0, 100.0, 4)
    ]
    return spark.createDataFrame(data, cols)


def test_build_kpi_daily_sales(mock_fact_sales):
    """Verifies daily group-bys and profit margin math."""
    result_df = build_kpi_daily_sales(mock_fact_sales)
    results = result_df.orderBy("date").collect()
    
    # Day 1 Checks: Rev = 150 (100+50), Cost = 90 (60+30), Units = 3
    assert results[0]["total_revenue"] == 150.0
    assert results[0]["total_cost"] == 90.0
    assert results[0]["total_units_sold"] == 3
    assert results[0]["total_profit"] == 60.0 # 150 - 90
    assert results[0]["profit_margin_pct"] == 40.0 # (60 / 150) * 100


def test_build_kpi_customer_performance(mock_fact_sales):
    """Verifies customer group-bys, distinct purchase days, and avg order value."""
    result_df = build_kpi_customer_performance(mock_fact_sales)
    results = result_df.orderBy("customer_id").collect()
    
    # Customer 1 Checks: Bought on Day 1 ($100) and Day 2 ($200)
    assert results[0]["total_spend"] == 300.0
    assert results[0]["total_items_purchased"] == 6 # 2 + 4
    assert results[0]["purchase_days"] == 2 # 2024-01-01 and 2024-01-02
    assert results[0]["avg_order_value"] == 150.0 # 300 / 2 days


def test_build_kpi_product_performance(mock_fact_sales):
    """Verifies product group-bys and profit margin math."""
    result_df = build_kpi_product_performance(mock_fact_sales)
    results = result_df.orderBy("product_id").collect()
    
    # Product 100 Checks: Rev = 150, Cost = 90
    assert results[0]["total_revenue"] == 150.0
    assert results[0]["total_profit"] == 60.0
    assert results[0]["profit_margin_pct"] == 40.0


def test_build_gold_sales_kpis(mock_fact_sales):
    """Verifies baseline daily sales aggregations."""
    result_df = build_gold_sales_kpis(mock_fact_sales)
    results = result_df.orderBy("date").collect()
    
    # Day 1 Checks
    assert results[0]["total_sales"] == 150.0
    assert results[0]["total_quantity"] == 3
    assert results[0]["total_cost"] == 90.0