from pyspark.sql.functions import (
    col,
    when,
    sum,
    avg,
    count,
    round,
    year,
    month,
    quarter,
    date_format,
    concat,
    lit,
    max,
)

def create_monthly_finance(df):
    return (
        df.groupBy("year","month","month_name","year_month")
        .agg(
            round(sum(when(col("finance_type")=="Income",col("amount")).otherwise(0)),2).alias("total_income"),
            round(sum(when(col("finance_type")=="Expense",col("amount")).otherwise(0)),2).alias("total_expense"),
            round(sum(when(col("spending_type")=="Essential",col("amount")).otherwise(0)),2).alias("essential_expense"),
            round(sum(when(col("spending_type")=="Discretionary",col("amount")).otherwise(0)),2).alias("discretionary_expense"),
            count("*").alias("transaction_count"),
        )
        .withColumn("net_savings", round(col("total_income")-col("total_expense"),2))
        .withColumn("savings_rate", round(when(col("total_income")>0,(col("net_savings")/col("total_income"))*100).otherwise(0),2))
        .withColumn("expense_income_ratio", round(when(col("total_income")>0,(col("total_expense")/col("total_income"))*100).otherwise(0),2))
        .orderBy("year","month")
    )


def create_quarterly_finance(df):
    return (
        df.groupBy("year","quarter","year_quarter")
        .agg(
            round(sum(when(col("finance_type")=="Income",col("amount")).otherwise(0)),2).alias("total_income"),
            round(sum(when(col("finance_type")=="Expense",col("amount")).otherwise(0)),2).alias("total_expense"),
            count("*").alias("transaction_count"),
        )
        .withColumn("net_savings", round(col("total_income")-col("total_expense"),2))
        .withColumn("savings_rate", round(when(col("total_income")>0,(col("net_savings")/col("total_income"))*100).otherwise(0),2))
        .orderBy("year","quarter")
    )


def create_yearly_finance(df):
    return (
        df.groupBy("year")
        .agg(
            round(sum(when(col("finance_type")=="Income",col("amount")).otherwise(0)),2).alias("total_income"),
            round(sum(when(col("finance_type")=="Expense",col("amount")).otherwise(0)),2).alias("total_expense"),
            count("*").alias("transaction_count"),
        )
        .withColumn("net_savings", round(col("total_income")-col("total_expense"),2))
        .withColumn("savings_rate", round(when(col("total_income")>0,(col("net_savings")/col("total_income"))*100).otherwise(0),2))
        .orderBy("year")
    )


def create_category_spending(df):
    return (
        expense_df.groupBy("year","month","year_month","svc_ctgr")
        .agg(
            round(sum("amount"),2).alias("total_spent"),
            count("*").alias("transaction_count"),
            round(avg("amount"),2).alias("avg_transaction"),
            round(max("amount"),2).alias("largest_transaction"),
        )
        .orderBy("year","month",col("total_spent").desc())
    )


def create_merchant_spending(df):
    return (
        expense_df.groupBy("year","month","year_month","txn_svc","svc_ctgr")
        .agg(
            round(sum("amount"),2).alias("total_spent"),
            count("*").alias("transaction_count"),
            round(avg("amount"),2).alias("avg_transaction"),
            round(max("amount"),2).alias("largest_transaction"),
        )
        .orderBy("year","month",col("total_spent").desc())
    )


def create_spending_trends(df):
    return (
        df.groupBy("txn_date","year","quarter","month","year_month","svc_ctgr")
        .agg(
            round(sum(when(col("finance_type")=="Income",col("amount")).otherwise(0)),2).alias("total_income"),
            round(sum(when(col("finance_type")=="Expense",col("amount")).otherwise(0)),2).alias("total_expense"),
            count("*").alias("transaction_count"),
        )
        .orderBy("txn_date")
    )


def create_financial_health(df):
    return (
        monthly_finance
        .withColumn(
            "essential_ratio",
            round(when(col("total_expense")>0,(col("essential_expense")/col("total_expense"))*100).otherwise(0),2)
        )
        .withColumn(
            "discretionary_ratio",
            round(when(col("total_expense")>0,(col("discretionary_expense")/col("total_expense"))*100).otherwise(0),2)
        )
        .withColumn(
            "savings_score",
            when(col("savings_rate")>=30,40)
            .when(col("savings_rate")>=20,35)
            .when(col("savings_rate")>=10,25)
            .when(col("savings_rate")>0,15)
            .otherwise(0)
        )
        .withColumn(
            "expense_control_score",
            when(col("expense_income_ratio")<=50,35)
            .when(col("expense_income_ratio")<=70,25)
            .when(col("expense_income_ratio")<=90,15)
            .otherwise(5)
        )
        .withColumn(
            "spending_control_score",
            when(col("discretionary_ratio")<=20,25)
            .when(col("discretionary_ratio")<=30,20)
            .when(col("discretionary_ratio")<=40,10)
            .otherwise(5)
        )
        .withColumn(
            "financial_health_score",
            col("savings_score")+col("expense_control_score")+col("spending_control_score")
        )
        .withColumn(
            "financial_health_status",
            when(col("financial_health_score")>=80,"Excellent")
            .when(col("financial_health_score")>=60,"Good")
            .when(col("financial_health_score")>=40,"Needs Attention")
            .otherwise("Critical")
        )
    )
