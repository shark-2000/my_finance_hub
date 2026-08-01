from pyspark.sql.functions import *
from pyspark.sql import SparkSession

spark = SparkSession.getActiveSession()



def split_ts(df):
    spark.conf.set(
    "spark.sql.session.timeZone",
    "Asia/Kolkata"
)
# Parse multiple transaction timestamp formats
    df = df.withColumn(
        "txn_timestamp",
        expr("""
            coalesce(
                -- Format: 19-12-2024, 13:56:38 IST
                try_to_timestamp(
                    replace(trans_timestamp, ' IST', ''),
                    'dd-MM-yyyy, HH:mm:ss'
                ),

                -- Format: 19-12-24, 13:56:38 IST
                try_to_timestamp(
                    replace(trans_timestamp, ' IST', ''),
                    'dd-MM-yy, HH:mm:ss'
                ),

                -- Salary format: 2024-12-31T18:54:16+05:30
                try_to_timestamp(
                    trans_timestamp,
                    "yyyy-MM-dd'T'HH:mm:ssXXX"
                )
            )
        """)
    )

    # Extract transaction date
    df = df.withColumn(
        "txn_date",
        to_date(
            col("txn_timestamp")
        )
    )

    # Extract transaction time
    df = df.withColumn(
        "txn_time",
        date_format(
            col("txn_timestamp"),
            "HH:mm:ss"
        )
    )

    # Select required Silver layer columns
    df = df.select(
        "action",
        "amount",
        "transaction_info",
        "txn_date",
        "txn_time"
    )
    return df


def update_salary_details(df):


    df = df.withColumn(
        "txn_id",
        when(
            col("transaction_info") == "salary",
            concat(
                lit("SALARY_"),
                date_format(
                    col("txn_date"),
                    "MMyy"
                )
            )
        )
        .when(
            col("transaction_info").contains("/"),
            expr(
                "get(split(transaction_info, '/'), 2)"
            )
        )
    )


    # ============================================================
    # Create Transaction Service
    # ============================================================

    df = df.withColumn(
        "txn_svc",
        when(
            col("transaction_info") == "salary",
            lit("Netlink")
        )
        .when(
            col("transaction_info").contains("/"),
            expr(
                "get(split(transaction_info, '/'), 3)"
            )
        )
    )
    return df

def add_service_category(df):

    # Normalize columns once
    txn_info = upper(col("transaction_info"))
    action = upper(col("action"))

    return df.withColumn(
        "svc_ctgr",

        # ====================================================
        # 1. SELF TRANSFER
        # ====================================================

        when(
            txn_info.contains("KATYAYAN"),
            "Self Transfer"
        )

        # ====================================================
        # 2. RENT
        # Must be before P2A because rent may also contain P2A
        # ====================================================

        .when(
            txn_info.rlike(
                r"SAKET\s+SHARMA|SHARMA\s+SHRIKANT"
            ),
            "Rent"
        )

        # ====================================================
        # 3. PERSON TRANSFER
        # Credit received through P2A
        # ====================================================

        .when(
            action.contains("CREDIT") &
            txn_info.contains("P2A"),
            "Person Transfer"
        )

        # ====================================================
        # 4. TO ACCOUNT
        # Remaining P2A transactions
        # ====================================================

        .when(
            txn_info.contains("P2A"),
            "To Account"
        )

        # ====================================================
        # 5. SALARY
        # ====================================================

        .when(
            txn_info.contains("SALARY"),
            "Salary"
        )

        # ====================================================
        # 6. FOOD
        # ====================================================

        .when(
            txn_info.rlike(
                "SWIGGY|ZOMATO|DOMINOS|ETERNAL|COF"
            ),
            "Food"
        )

        # ====================================================
        # 7. GROCERY
        # ====================================================

        .when(
            txn_info.rlike(
                "BLINKIT|ZEPTO|VEG|STORE"
            ),
            "Grocery"
        )

        # ====================================================
        # 8. TELECOM
        # ====================================================

        .when(
            txn_info.rlike(
                "AIRTEL|JIO"
            ),
            "Telecom"
        )

        # ====================================================
        # 9. SHOPPING
        # ====================================================

        .when(
            txn_info.rlike(
                "AMAZON|FLIPKART"
            ),
            "Shopping"
        )

        # ====================================================
        # 10. TRAVEL
        # ====================================================

        .when(
            txn_info.rlike(
                "UBER|OLA|INDIGO|RAIL"
            ),
            "Travel"
        )

        # ====================================================
        # 11. HOTEL
        # ====================================================

        .when(
            txn_info.contains("HOTEL"),
            "Hotel"
        )

        # ====================================================
        # 12. MOVIES & ENTERTAINMENT
        # ====================================================

        .when(
            txn_info.rlike(
                "ENTERTAINMENT|BOOK"
            ),
            "Movies & Entertainment"
        )

        # ====================================================
        # 13. EDUCATION
        # ====================================================

        .when(
            txn_info.rlike(
                "UDEMY|COURSERA"
            ),
            "Education"
        )

        # ====================================================
        # 14. MEDICAL
        # ====================================================

        .when(
            txn_info.contains("PHARMA"),
            "Meds"
        )

        # ====================================================
        # DEFAULT
        # ====================================================

        .otherwise(
            "Others"
        )
    )
    return df

