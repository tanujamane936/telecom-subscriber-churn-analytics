from pyspark import pipelines as dp
from pyspark.sql import functions as F

def rate(n, d):
    return F.when(d == 0, F.lit(0.0)).otherwise(F.round(n / d * 100, 2))

def div(n, d):
    return F.when(d == 0, F.lit(0.0)).otherwise(F.round(n / d, 2))

def cnt(cond):
    return F.sum(F.when(cond, 1).otherwise(0))

def by_reason(r):
    return cnt((F.col("subscriber_status") == "CHURNED") & (F.col("churn_reason") == r))

@dp.materialized_view
def gold_churn_summary():
    s = spark.read.table("silver_subscribers")
    p = spark.read.table("silver_plans").select("plan_id", F.col("plan_name").alias("pn"), F.col("plan_type").alias("pt"))
    d = s.join(p, "plan_id", "left")
    d = d.withColumn("plan_name", F.coalesce("pn", F.lit("UNKNOWN")))
    d = d.withColumn("plan_type", F.coalesce("pt", F.lit("UNKNOWN")))
    g = d.groupBy("region", "plan_type", "plan_name").agg(
        F.count("*").alias("total_subscribers"),
        cnt(F.col("subscriber_status") == "ACTIVE").alias("active_subscribers"),
        cnt(F.col("subscriber_status") == "CHURNED").alias("churned_subscribers"),
        by_reason("PRICE").alias("churned_by_price"),
        by_reason("NETWORK_QUALITY").alias("churned_by_network"),
        by_reason("COMPETITOR_OFFER").alias("churned_by_competitor"),
        by_reason("POOR_SERVICE").alias("churned_by_service"),
        by_reason("RELOCATION").alias("churned_by_relocation"))
    return g.withColumn("churn_rate_percentage", rate(F.col("churned_subscribers"), F.col("total_subscribers")))

@dp.materialized_view
def gold_usage_summary():
    u = spark.read.table("silver_usage")
    s = spark.read.table("silver_subscribers").select("subscriber_id", "region", "plan_id")
    p = spark.read.table("silver_plans").select("plan_id", F.col("plan_type").alias("pt"))
    d = u.join(s, "subscriber_id", "left").join(p, "plan_id", "left")
    d = d.withColumn("region", F.coalesce("region", F.lit("UNKNOWN")))
    d = d.withColumn("plan_type", F.coalesce("pt", F.lit("UNKNOWN")))
    g = d.groupBy("usage_month", "region", "plan_type").agg(
        F.count("*").alias("usage_subscribers"),
        F.sum("data_used_gb").alias("total_data_gb"),
        F.sum("voice_minutes").alias("total_voice_minutes"),
        F.sum("sms_count").alias("total_sms"),
        F.sum("dropped_calls").alias("total_dropped_calls"),
        F.sum("bill_amount").alias("total_revenue"))
    g = g.withColumn("avg_revenue_per_subscriber", div(F.col("total_revenue"), F.col("usage_subscribers")))
    return g.withColumn("avg_data_gb_per_subscriber", div(F.col("total_data_gb"), F.col("usage_subscribers")))

@dp.materialized_view
def gold_ticket_summary():
    t = spark.read.table("silver_tickets")
    s = spark.read.table("silver_subscribers").select("subscriber_id", "region")
    d = t.join(s, "subscriber_id", "left")
    d = d.withColumn("region", F.coalesce("region", F.lit("UNKNOWN")))
    d = d.withColumn("created_month", F.trunc("created_date", "month"))
    g = d.groupBy("created_month", "region", "category").agg(
        F.count("*").alias("total_tickets"),
        F.countDistinct("subscriber_id").alias("subscribers_with_tickets"),
        cnt(F.col("ticket_status") == "RESOLVED").alias("resolved_tickets"),
        cnt(F.col("ticket_status") == "OPEN").alias("open_tickets"),
        cnt(F.col("ticket_status") == "ESCALATED").alias("escalated_tickets"),
        cnt(F.col("priority") == "HIGH").alias("high_priority_tickets"),
        F.sum(F.when(F.col("ticket_status") == "RESOLVED", F.col("resolution_hours")).otherwise(0.0)).alias("total_resolution_hours"))
    return g.withColumn("avg_resolution_hours", div(F.col("total_resolution_hours"), F.col("resolved_tickets")))

@dp.materialized_view
def gold_churn_drivers():
    s = spark.read.table("silver_subscribers")
    p = spark.read.table("silver_plans").select("plan_id", F.col("plan_type").alias("pt"))
    u = spark.read.table("silver_usage").groupBy("subscriber_id").agg(
        F.count("*").alias("m"), F.sum("dropped_calls").alias("sd"), F.sum("bill_amount").alias("sb"))
    u = u.select("subscriber_id", (F.col("sd") / F.col("m")).alias("avg_dropped"), (F.col("sb") / F.col("m")).alias("avg_bill"))
    t = spark.read.table("silver_tickets").groupBy("subscriber_id").agg(
        F.count("*").alias("tc"), cnt(F.col("ticket_status") != "RESOLVED").alias("uc"))
    d = s.join(p, "plan_id", "left").join(u, "subscriber_id", "left").join(t, "subscriber_id", "left")
    d = d.withColumn("plan_type", F.coalesce("pt", F.lit("UNKNOWN")))
    d = d.withColumn("tc", F.coalesce("tc", F.lit(0)))
    d = d.withColumn("uc", F.coalesce("uc", F.lit(0)))
    d = d.withColumn("ticket_band", F.when(F.col("tc") == 0, "NO_TICKETS").when(F.col("tc") <= 2, "1_TO_2_TICKETS").otherwise("3_OR_MORE_TICKETS"))
    d = d.withColumn("network_band", F.when(F.col("avg_dropped").isNull(), "NO_USAGE").when(F.col("avg_dropped") <= 2, "GOOD").when(F.col("avg_dropped") <= 4, "FAIR").otherwise("POOR"))
    g = d.groupBy("plan_type", "ticket_band", "network_band").agg(
        F.count("*").alias("total_subscribers"),
        cnt(F.col("subscriber_status") == "CHURNED").alias("churned_subscribers"),
        F.sum("uc").alias("unresolved_tickets"),
        F.round(F.avg("avg_bill"), 2).alias("avg_monthly_bill"))
    return g.withColumn("churn_rate_percentage", rate(F.col("churned_subscribers"), F.col("total_subscribers")))
