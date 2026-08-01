"""
gold_helper — pure Silver -> Gold transformations for my_finance_hub_etl.

No pyspark.pipelines import, no writes, no actions. Every function is
`df = create_something(df)`, so it works identically inside a
@dp.materialized_view body, in an interactive notebook, or under pytest.

Each create_* function accepts EITHER raw silver transactions or an
already-enriched df, so this is valid on its own:

    df = spark.table(SILVER_TABLE)
    df = create_monthly_finance(df)

Nothing here calls df.count(), collect(), toPandas() or saveAsTable() —
those are unsafe inside a pipeline dataset definition.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# Bump this on every edit. Lets you confirm which copy of the module a
# pipeline actually loaded:  print(gold_helper.__file__, HELPER_VERSION)
HELPER_VERSION = "2026-08-01.1"

# ============================================================
# CONFIGURATION
# ============================================================

SILVER_TABLE = "myfinancehub.new_silver.transactions"

GOLD_SCHEMA = "myfinancehub.new_gold"

GOLD_ENRICHED = f"{GOLD_SCHEMA}.transactions_enriched"
GOLD_MONTHLY = f"{GOLD_SCHEMA}.monthly_finance"
GOLD_QUARTERLY = f"{GOLD_SCHEMA}.quarterly_finance"
GOLD_YEARLY = f"{GOLD_SCHEMA}.yearly_finance"
GOLD_CATEGORY = f"{GOLD_SCHEMA}.category_spending"
GOLD_MERCHANT = f"{GOLD_SCHEMA}.merchant_spending"
GOLD_TRENDS = f"{GOLD_SCHEMA}.spending_trends"
GOLD_FINANCIAL_HEALTH = f"{GOLD_SCHEMA}.financial_health"

# Money moving between your own accounts is not spending.
TRANSFER_CATEGORIES = ["Self Transfer", "To Account"]

ESSENTIAL_CATEGORIES = ["Rent", "Grocery", "Telecom", "Meds", "Food"]

DISCRETIONARY_CATEGORIES = [
    "Education",
    "Shopping",
    "Movies & Entertainment",
    "Hotel",
    "Travel",
]


# ============================================================
# INTERNAL HELPERS
# ============================================================


def _sum_where(flag_col: str, flag_value: str, amount_col: str = "amount"):
    """Rounded sum of `amount_col` for rows where flag_col == flag_value."""
    return F.round(
        F.sum(
            F.when(F.col(flag_col) == flag_value, F.col(amount_col)).otherwise(0)
        ),
        2,
    )


def _pct(numerator: str, denominator: str):
    """numerator / denominator as a percentage, 0 when denominator <= 0."""
    return F.round(
        F.when(
            F.col(denominator) > 0,
            (F.col(numerator) / F.col(denominator)) * 100,
        ).otherwise(0),
        2,
    )


def _ensure_enriched(df: DataFrame) -> DataFrame:
    """Enrich only if it has not been enriched already.

    Inspects df.columns — metadata only, no Spark job triggered.
    """
    if "finance_type" not in df.columns or "year_month" not in df.columns:
        return create_enriched_transactions(df)
    return df


# ============================================================
# ENRICHMENT
# ============================================================


def add_date_parts(df: DataFrame, date_col: str = "txn_date") -> DataFrame:
    """Cast amount to double and derive calendar columns from txn_date."""
    return (
        df.withColumn("amount", F.col("amount").cast("double"))
        .withColumn("year", F.year(F.col(date_col)))
        .withColumn("month", F.month(F.col(date_col)))
        .withColumn("quarter", F.quarter(F.col(date_col)))
        .withColumn("year_month", F.date_format(F.col(date_col), "yyyy-MM"))
        .withColumn("month_name", F.date_format(F.col(date_col), "MMM"))
        .withColumn(
            "year_quarter",
            F.concat(
                F.year(F.col(date_col)),
                F.lit("-Q"),
                F.quarter(F.col(date_col)),
            ),
        )
    )


def add_finance_type(df: DataFrame) -> DataFrame:
    """Tag each row as Transfer / Income / Expense / Unknown."""
    return df.withColumn(
        "finance_type",
        F.when(F.col("svc_ctgr").isin(TRANSFER_CATEGORIES), "Transfer")
        .when(F.lower(F.col("action")).contains("credit"), "Income")
        .when(F.lower(F.col("action")).contains("debit"), "Expense")
        .otherwise("Unknown"),
    )


def add_spending_type(df: DataFrame) -> DataFrame:
    """Tag each row as Essential / Discretionary / Transfer / Income / Other."""
    return df.withColumn(
        "spending_type",
        F.when(F.col("svc_ctgr").isin(ESSENTIAL_CATEGORIES), "Essential")
        .when(F.col("svc_ctgr").isin(DISCRETIONARY_CATEGORIES), "Discretionary")
        .when(F.col("finance_type") == "Transfer", "Transfer")
        .when(F.col("finance_type") == "Income", "Income")
        .otherwise("Other"),
    )


def add_processed_date(df: DataFrame, col_name: str = "processedDate"):
    """Audit column. Kept out of the create_* functions so aggregations
    stay deterministic and easy to assert on in tests."""
    return df.withColumn(col_name, F.current_timestamp())


def create_enriched_transactions(df: DataFrame) -> DataFrame:
    """Silver -> analysis-ready. Back this with one materialized view and
    let every other gold dataset read it."""
    df = add_date_parts(df)
    df = add_finance_type(df)
    df = add_spending_type(df)
    return df


def filter_expenses(df: DataFrame) -> DataFrame:
    """Genuine expenses only — transfers between own accounts excluded."""
    return _ensure_enriched(df).filter(F.col("finance_type") == "Expense")


def filter_income(df: DataFrame) -> DataFrame:
    return _ensure_enriched(df).filter(F.col("finance_type") == "Income")


# ============================================================
# GOLD BUILDERS
#
# No orderBy: Delta does not preserve sort order on read, so it would
# only buy a shuffle. Use cluster_by on the decorator instead.
# ============================================================


def create_monthly_finance(df: DataFrame) -> DataFrame:
    """Income, expense, savings and ratios per month."""
    df = _ensure_enriched(df)

    return (
        df.groupBy("year", "month", "month_name", "year_month")
        .agg(
            _sum_where("finance_type", "Income").alias("total_income"),
            _sum_where("finance_type", "Expense").alias("total_expense"),
            _sum_where("spending_type", "Essential").alias("essential_expense"),
            _sum_where("spending_type", "Discretionary").alias(
                "discretionary_expense"
            ),
            F.count("*").alias("transaction_count"),
        )
        .withColumn(
            "net_savings",
            F.round(F.col("total_income") - F.col("total_expense"), 2),
        )
        .withColumn("savings_rate", _pct("net_savings", "total_income"))
        .withColumn(
            "expense_income_ratio", _pct("total_expense", "total_income")
        )
    )


def create_quarterly_finance(df: DataFrame) -> DataFrame:
    """Income, expense and savings per quarter."""
    df = _ensure_enriched(df)

    return (
        df.groupBy("year", "quarter", "year_quarter")
        .agg(
            _sum_where("finance_type", "Income").alias("total_income"),
            _sum_where("finance_type", "Expense").alias("total_expense"),
            F.count("*").alias("transaction_count"),
        )
        .withColumn(
            "net_savings",
            F.round(F.col("total_income") - F.col("total_expense"), 2),
        )
        .withColumn("savings_rate", _pct("net_savings", "total_income"))
    )


def create_yearly_finance(df: DataFrame) -> DataFrame:
    """Income, expense and savings per year."""
    df = _ensure_enriched(df)

    return (
        df.groupBy("year")
        .agg(
            _sum_where("finance_type", "Income").alias("total_income"),
            _sum_where("finance_type", "Expense").alias("total_expense"),
            F.count("*").alias("transaction_count"),
        )
        .withColumn(
            "net_savings",
            F.round(F.col("total_income") - F.col("total_expense"), 2),
        )
        .withColumn("savings_rate", _pct("net_savings", "total_income"))
    )


def _spend_agg(df: DataFrame, group_cols: list) -> DataFrame:
    """Shared aggregation for the category and merchant spending tables."""
    return df.groupBy(*group_cols).agg(
        F.round(F.sum("amount"), 2).alias("total_spent"),
        F.count("*").alias("transaction_count"),
        F.round(F.avg("amount"), 2).alias("avg_transaction"),
        F.round(F.max("amount"), 2).alias("largest_transaction"),
    )


def create_category_spending(df: DataFrame) -> DataFrame:
    """Expense breakdown by category, per month."""
    return _spend_agg(
        filter_expenses(df),
        ["year", "month", "year_month", "svc_ctgr"],
    )


def create_merchant_spending(df: DataFrame) -> DataFrame:
    """Expense breakdown by merchant/service, per month."""
    return _spend_agg(
        filter_expenses(df),
        ["year", "month", "year_month", "txn_svc", "svc_ctgr"],
    )


def create_spending_trends(df: DataFrame) -> DataFrame:
    """Daily time series. Roll up client-side to weekly/monthly/etc."""
    df = _ensure_enriched(df)

    return df.groupBy(
        "txn_date", "year", "quarter", "month", "year_month", "svc_ctgr"
    ).agg(
        _sum_where("finance_type", "Income").alias("total_income"),
        _sum_where("finance_type", "Expense").alias("total_expense"),
        F.count("*").alias("transaction_count"),
    )


def create_financial_health(df: DataFrame) -> DataFrame:
    """Monthly financial health score, max 100.

    Accepts the monthly_finance output, or raw/enriched transactions
    (in which case the monthly rollup is computed first).

        savings           40 pts
        expense control   35 pts
        spending control  25 pts
    """
    if "savings_rate" not in df.columns:
        df = create_monthly_finance(df)

    return (
        df.withColumn(
            "essential_ratio", _pct("essential_expense", "total_expense")
        )
        .withColumn(
            "discretionary_ratio", _pct("discretionary_expense", "total_expense")
        )
        .withColumn(
            "savings_score",
            F.when(F.col("savings_rate") >= 30, 40)
            .when(F.col("savings_rate") >= 20, 35)
            .when(F.col("savings_rate") >= 10, 25)
            .when(F.col("savings_rate") > 0, 15)
            .otherwise(0),
        )
        .withColumn(
            "expense_control_score",
            F.when(F.col("expense_income_ratio") <= 50, 35)
            .when(F.col("expense_income_ratio") <= 70, 25)
            .when(F.col("expense_income_ratio") <= 90, 15)
            .otherwise(5),
        )
        .withColumn(
            "spending_control_score",
            F.when(F.col("discretionary_ratio") <= 20, 25)
            .when(F.col("discretionary_ratio") <= 30, 20)
            .when(F.col("discretionary_ratio") <= 40, 10)
            .otherwise(5),
        )
        .withColumn(
            "financial_health_score",
            F.col("savings_score")
            + F.col("expense_control_score")
            + F.col("spending_control_score"),
        )
        .withColumn(
            "financial_health_status",
            F.when(F.col("financial_health_score") >= 80, "Excellent")
            .when(F.col("financial_health_score") >= 60, "Good")
            .when(F.col("financial_health_score") >= 40, "Needs Attention")
            .otherwise("Critical"),
        )
    )