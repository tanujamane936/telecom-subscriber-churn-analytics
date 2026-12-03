tables = [
    "bronze_plans", "bronze_subscribers", "bronze_usage", "bronze_tickets",
    "silver_plans", "silver_subscribers", "silver_usage", "silver_tickets",
    "silver_plans_rejected", "silver_subscribers_rejected",
    "silver_usage_rejected", "silver_tickets_rejected",
    "gold_churn_summary", "gold_usage_summary",
    "gold_ticket_summary", "gold_churn_drivers",
]
for t in tables:
    print(t, spark.table(f"telecom.default.{t}").count())
