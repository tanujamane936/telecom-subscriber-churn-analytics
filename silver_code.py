from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def clean_text(df, cols):
    for c in cols:
        t = F.trim(F.col(c))
        df = df.withColumn(c, F.when(t == "", None).otherwise(t))
    return df

def to_date_safe(df, c):
    return df.withColumn(c, F.expr(f"try_to_date({c}, 'yyyy-MM-dd')"))

def to_number_safe(df, c, t="double"):
    return df.withColumn(c, F.expr(f"try_cast({c} as {t})"))

def add_duplicate_rule(df, key):
    return df.withColumn("duplicate_count", F.count("*").over(Window.partitionBy(key)))

def add_validation(df, rules):
    reasons = [F.when(cond, F.lit(code)) for cond, code in rules]
    df = df.withColumn("validation_reason", F.concat_ws(";", *reasons))
    return df.withColumn(
        "record_status",
        F.when(F.col("validation_reason") == "", "VALID").otherwise("REJECTED"),
    )

def add_rejection_metadata(df):
    return df.withColumn("rejected_timestamp", F.current_timestamp())

def split_tables(base, drop_cols):
    @dp.materialized_view(name=f"silver_{base}")
    def _valid():
        return (
            spark.read.table(f"silver_{base}_validated")
            .filter("record_status = 'VALID'")
            .drop(*drop_cols)
        )

    @dp.materialized_view(name=f"silver_{base}_rejected")
    def _rejected():
        return add_rejection_metadata(
            spark.read.table(f"silver_{base}_validated")
            .filter("record_status = 'REJECTED'")
        )

def missing(c):
    return F.col(c).isNull()

def bad_number(c):
    return F.col(c).isNull() | (F.col(c) < 0)


# ---------- PLANS ----------
@dp.materialized_view
def silver_plans_validated():
    df = spark.read.table("bronze_plans")
    df = clean_text(df, ["plan_id", "plan_name", "plan_type"])
    df = (df.withColumn("plan_name", F.initcap("plan_name"))
            .withColumn("plan_type", F.upper("plan_type")))
    for c in ["monthly_fee", "data_limit_gb", "voice_limit_minutes", "contract_months"]:
        df = to_number_safe(df, c)
    df = add_duplicate_rule(df, "plan_id")
    rules = [
        (missing("plan_id"), "MISSING_PLAN_ID"),
        (missing("plan_name"), "MISSING_PLAN_NAME"),
        (missing("plan_type") | ~F.col("plan_type").isin("PREPAID", "POSTPAID"), "INVALID_PLAN_TYPE"),
        (missing("monthly_fee") | (F.col("monthly_fee") <= 0), "INVALID_MONTHLY_FEE"),
        (missing("data_limit_gb") | (F.col("data_limit_gb") <= 0), "INVALID_DATA_LIMIT"),
        (bad_number("voice_limit_minutes"), "INVALID_VOICE_LIMIT"),
        (bad_number("contract_months"), "INVALID_CONTRACT_MONTHS"),
        (F.col("plan_id").isNotNull() & (F.col("duplicate_count") > 1), "DUPLICATE_PLAN_ID"),
    ]
    return add_validation(df, rules)

split_tables("plans", ["duplicate_count", "validation_reason"])


# ---------- SUBSCRIBERS ----------
@dp.materialized_view
def silver_subscribers_validated():
    df = spark.read.table("bronze_subscribers")
    df = clean_text(df, ["subscriber_id", "subscriber_name", "gender", "region",
                         "plan_id", "subscriber_status", "churn_reason"])
    df = (df.withColumn("subscriber_name", F.initcap("subscriber_name"))
            .withColumn("region", F.initcap("region"))
            .withColumn("gender", F.upper("gender"))
            .withColumn("subscriber_status", F.upper("subscriber_status"))
            .withColumn("churn_reason", F.upper("churn_reason")))
    df = clean_text(df, ["activation_date", "churn_date"])
    df = df.withColumn("churn_date_raw", F.col("churn_date"))
    df = to_date_safe(df, "activation_date")
    df = to_date_safe(df, "churn_date")
    df = add_duplicate_rule(df, "subscriber_id")

    status_ok = F.coalesce(
        ((F.col("subscriber_status") == "ACTIVE") & F.col("churn_date_raw").isNull())
        | ((F.col("subscriber_status") == "CHURNED")
           & F.col("churn_date").isNotNull()
           & (F.col("churn_date") >= F.col("activation_date"))),
        F.lit(False),
    )
    reasons = ["PRICE", "NETWORK_QUALITY", "COMPETITOR_OFFER", "POOR_SERVICE", "RELOCATION"]
    rules = [
        (missing("subscriber_id"), "MISSING_SUBSCRIBER_ID"),
        (missing("subscriber_name"), "MISSING_SUBSCRIBER_NAME"),
        (missing("gender") | ~F.col("gender").isin("MALE", "FEMALE", "OTHER"), "INVALID_GENDER"),
        (missing("region"), "MISSING_REGION"),
        (missing("plan_id"), "MISSING_PLAN_ID"),
        (missing("activation_date") | (F.col("activation_date") > F.current_date()), "INVALID_ACTIVATION_DATE"),
        (missing("subscriber_status") | ~F.col("subscriber_status").isin("ACTIVE", "CHURNED"), "INVALID_SUBSCRIBER_STATUS"),
        (~status_ok, "CHURN_STATUS_MISMATCH"),
        (F.col("churn_reason").isNotNull() & ~F.col("churn_reason").isin(*reasons), "INVALID_CHURN_REASON"),
        (F.col("subscriber_id").isNotNull() & (F.col("duplicate_count") > 1), "DUPLICATE_SUBSCRIBER_ID"),
    ]
    return add_validation(df, rules)

split_tables("subscribers", ["duplicate_count", "validation_reason", "churn_date_raw"])


# ---------- USAGE ----------
@dp.materialized_view
def silver_usage_validated():
    df = spark.read.table("bronze_usage")
    df = clean_text(df, ["usage_id", "subscriber_id", "usage_month"])
    df = to_date_safe(df, "usage_month")
    df = to_number_safe(df, "data_used_gb")
    df = to_number_safe(df, "voice_minutes", "integer")
    df = to_number_safe(df, "sms_count", "integer")
    df = to_number_safe(df, "dropped_calls", "integer")
    df = to_number_safe(df, "bill_amount")
    df = add_duplicate_rule(df, "usage_id")
    rules = [
        (missing("usage_id"), "MISSING_USAGE_ID"),
        (missing("subscriber_id"), "MISSING_SUBSCRIBER_ID"),
        (missing("usage_month"), "INVALID_USAGE_MONTH"),
        (bad_number("data_used_gb"), "INVALID_DATA_USED"),
        (bad_number("voice_minutes"), "INVALID_VOICE_MINUTES"),
        (bad_number("sms_count"), "INVALID_SMS_COUNT"),
        (bad_number("dropped_calls"), "INVALID_DROPPED_CALLS"),
        (bad_number("bill_amount"), "INVALID_BILL_AMOUNT"),
        (F.col("usage_id").isNotNull() & (F.col("duplicate_count") > 1), "DUPLICATE_USAGE_ID"),
    ]
    return add_validation(df, rules)

split_tables("usage", ["duplicate_count", "validation_reason"])


# ---------- TICKETS ----------
@dp.materialized_view
def silver_tickets_validated():
    df = spark.read.table("bronze_tickets")
    df = clean_text(df, ["ticket_id", "subscriber_id", "created_date",
                         "category", "priority", "ticket_status"])
    df = (df.withColumn("category", F.upper("category"))
            .withColumn("priority", F.upper("priority"))
            .withColumn("ticket_status", F.upper("ticket_status")))
    df = to_date_safe(df, "created_date")
    df = to_number_safe(df, "resolution_hours")
    df = add_duplicate_rule(df, "ticket_id")

    status_ok = F.coalesce(
        ((F.col("ticket_status") == "RESOLVED")
         & F.col("resolution_hours").isNotNull()
         & (F.col("resolution_hours") >= 0))
        | (F.col("ticket_status").isin("OPEN", "ESCALATED")
           & F.col("resolution_hours").isNull()),
        F.lit(False),
    )
    rules = [
        (missing("ticket_id"), "MISSING_TICKET_ID"),
        (missing("subscriber_id"), "MISSING_SUBSCRIBER_ID"),
        (missing("created_date") | (F.col("created_date") > F.current_date()), "INVALID_CREATED_DATE"),
        (missing("category") | ~F.col("category").isin("BILLING", "NETWORK", "DEVICE", "PLAN_CHANGE", "OTHER"), "INVALID_CATEGORY"),
        (missing("priority") | ~F.col("priority").isin("LOW", "MEDIUM", "HIGH"), "INVALID_PRIORITY"),
        (missing("ticket_status") | ~F.col("ticket_status").isin("OPEN", "RESOLVED", "ESCALATED"), "INVALID_TICKET_STATUS"),
        (~status_ok, "TICKET_STATUS_MISMATCH"),
        (F.col("ticket_id").isNotNull() & (F.col("duplicate_count") > 1), "DUPLICATE_TICKET_ID"),
    ]
    return add_validation(df, rules)

split_tables("tickets", ["duplicate_count", "validation_reason"])
