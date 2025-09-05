from pyspark.sql import SparkSession

# Create a SparkSession
spark = SparkSession.builder \
    .appName("Customer360StreamlinedAnalytics") \
    .enableHiveSupport() \
    .getOrCreate()

# Define S3 bucket
s3_bucket = "customer360insights"

# Load data from Hive
spark.sql("USE customer360")

# ==================== CORE TRANSFORMATIONS ====================

# Transformation 1: Identify High-Value Customers (Top 20% by spending)
spark.sql("""
    CREATE OR REPLACE VIEW high_value_customers AS
    SELECT c.customer_id,
           c.customer_name,
           c.email,
           SUM(o.total_amount) AS total_spent,
           COUNT(DISTINCT o.order_id) AS total_orders,
           ROUND(AVG(o.total_amount), 2) AS avg_order_value
    FROM customers_enriched c
    JOIN orders_with_details o ON c.customer_id = o.customer_id
    GROUP BY c.customer_id, c.customer_name, c.email
    HAVING SUM(o.total_amount) >= (
        SELECT PERCENTILE_APPROX(total_customer_spend, 0.8) 
        FROM (
            SELECT SUM(total_amount) as total_customer_spend 
            FROM orders_with_details 
            GROUP BY customer_id
        ) customer_totals
    )
""")

# Transformation 2: Customer Segmentation by Purchase Behavior
spark.sql("""
    CREATE OR REPLACE VIEW customer_behavior_segments AS
    SELECT c.customer_id,
           c.customer_name,
           COUNT(DISTINCT o.order_id) AS order_frequency,
           DATEDIFF(CURRENT_DATE, MAX(o.order_date)) AS days_since_last_purchase,
           SUM(o.total_amount) AS total_value,
           CASE 
               WHEN COUNT(DISTINCT o.order_id) >= 5 AND DATEDIFF(CURRENT_DATE, MAX(o.order_date)) <= 60 THEN 'Loyal Active'
               WHEN COUNT(DISTINCT o.order_id) >= 3 AND SUM(o.total_amount) >= 1000 THEN 'High Value'
               WHEN DATEDIFF(CURRENT_DATE, MAX(o.order_date)) <= 30 THEN 'Recent Buyer'
               WHEN DATEDIFF(CURRENT_DATE, MAX(o.order_date)) > 180 THEN 'At Risk'
               ELSE 'Regular'
           END AS customer_segment
    FROM customers_enriched c
    JOIN orders_with_details o ON c.customer_id = o.customer_id
    GROUP BY c.customer_id, c.customer_name
""")

# Transformation 3: Product Category Revenue Analysis
spark.sql("""
    CREATE OR REPLACE VIEW category_revenue_analysis AS
    SELECT p.category,
           COUNT(DISTINCT o.customer_id) AS unique_customers,
           COUNT(DISTINCT o.order_id) AS total_orders,
           SUM(oi.quantity) AS total_units_sold,
           ROUND(SUM(oi.price * oi.quantity), 2) AS total_revenue,
           ROUND(AVG(oi.price * oi.quantity), 2) AS avg_order_item_value
    FROM orders_with_details o
    JOIN order_items oi ON o.order_id = oi.order_id
    JOIN products_enriched p ON oi.product_id = p.product_id
    GROUP BY p.category
""")

# ==================== STREAMLINED REPORTS ====================

# Report 1: Executive Customer Summary
executive_customer_summary_df = spark.sql("""
    SELECT c.customer_id,
           c.customer_name,
           c.email,
           c.age,
           c.city,
           c.state,
           hvc.total_spent,
           hvc.total_orders,
           hvc.avg_order_value,
           cbs.customer_segment,
           cbs.days_since_last_purchase,
           CASE 
               WHEN hvc.customer_id IS NOT NULL THEN 'High Value'
               ELSE 'Standard'
           END AS value_tier
    FROM customers_enriched c
    LEFT JOIN high_value_customers hvc ON c.customer_id = hvc.customer_id
    LEFT JOIN customer_behavior_segments cbs ON c.customer_id = cbs.customer_id
    ORDER BY COALESCE(hvc.total_spent, 0) DESC
""")

# Report 2: Sales Performance by Region
regional_performance_df = spark.sql("""
    SELECT c.state,
           COUNT(DISTINCT c.customer_id) AS total_customers,
           COUNT(DISTINCT o.order_id) AS total_orders,
           ROUND(SUM(o.total_amount), 2) AS total_revenue,
           ROUND(AVG(o.total_amount), 2) AS avg_order_value,
           COUNT(DISTINCT hvc.customer_id) AS high_value_customers
    FROM customers_enriched c
    JOIN orders_with_details o ON c.customer_id = o.customer_id
    LEFT JOIN high_value_customers hvc ON c.customer_id = hvc.customer_id
    GROUP BY c.state
    ORDER BY total_revenue DESC
""")

# Report 3: Product Category Performance Dashboard
category_performance_dashboard_df = spark.sql("""
    SELECT cra.category,
           cra.unique_customers,
           cra.total_orders,
           cra.total_units_sold,
           cra.total_revenue,
           cra.avg_order_item_value,
           ROUND(cra.total_revenue * 100.0 / SUM(cra.total_revenue) OVER (), 2) AS revenue_percentage,
           RANK() OVER (ORDER BY cra.total_revenue DESC) as revenue_rank
    FROM category_revenue_analysis cra
    ORDER BY cra.total_revenue DESC
""")

# Report 4: Customer Retention Risk Assessment
retention_risk_assessment_df = spark.sql("""
    SELECT cbs.customer_segment,
           COUNT(DISTINCT cbs.customer_id) AS customer_count,
           ROUND(AVG(cbs.total_value), 2) AS avg_customer_value,
           ROUND(AVG(cbs.days_since_last_purchase), 2) AS avg_days_since_last_purchase,
           ROUND(AVG(cbs.order_frequency), 2) AS avg_order_frequency,
           ROUND(SUM(cbs.total_value), 2) AS total_segment_value,
           CASE 
               WHEN AVG(cbs.days_since_last_purchase) > 150 THEN 'High Risk'
               WHEN AVG(cbs.days_since_last_purchase) > 90 THEN 'Medium Risk'
               ELSE 'Low Risk'
           END AS retention_risk
    FROM customer_behavior_segments cbs
    GROUP BY cbs.customer_segment
    ORDER BY total_segment_value DESC
""")

# Report 5: Monthly Revenue Trends
monthly_revenue_trends_df = spark.sql("""
    SELECT DATE_FORMAT(o.order_date, 'yyyy-MM') AS order_month,
           COUNT(DISTINCT o.order_id) AS total_orders,
           COUNT(DISTINCT o.customer_id) AS unique_customers,
           ROUND(SUM(o.total_amount), 2) AS monthly_revenue,
           ROUND(AVG(o.total_amount), 2) AS avg_order_value,
           COUNT(DISTINCT hvc.customer_id) AS high_value_orders
    FROM orders_with_details o
    LEFT JOIN high_value_customers hvc ON o.customer_id = hvc.customer_id
    WHERE o.order_date >= DATE_SUB(CURRENT_DATE, 365)
    GROUP BY DATE_FORMAT(o.order_date, 'yyyy-MM')
    ORDER BY order_month DESC
""")

# Report 6: Top Customers by Geographic Location
top_customers_by_location_df = spark.sql("""
    SELECT c.state,
           c.city,
           c.customer_name,
           c.email,
           hvc.total_spent,
           hvc.total_orders,
           cbs.customer_segment,
           ROW_NUMBER() OVER (PARTITION BY c.state ORDER BY hvc.total_spent DESC) as state_rank
    FROM customers_enriched c
    JOIN high_value_customers hvc ON c.customer_id = hvc.customer_id
    JOIN customer_behavior_segments cbs ON c.customer_id = cbs.customer_id
    WHERE hvc.total_spent IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY c.state ORDER BY hvc.total_spent DESC) <= 3
    ORDER BY c.state, hvc.total_spent DESC
""")

# Report 7: Product Category Cross-Purchase Analysis
category_cross_purchase_df = spark.sql("""
    SELECT DISTINCT p1.category AS primary_category,
           p2.category AS secondary_category,
           COUNT(DISTINCT o.customer_id) AS customers_bought_both,
           ROUND(AVG(o.total_amount), 2) AS avg_order_value_combination
    FROM orders_with_details o
    JOIN order_items oi1 ON o.order_id = oi1.order_id
    JOIN order_items oi2 ON o.order_id = oi2.order_id AND oi1.product_id != oi2.product_id
    JOIN products_enriched p1 ON oi1.product_id = p1.product_id
    JOIN products_enriched p2 ON oi2.product_id = p2.product_id
    WHERE p1.category < p2.category  -- Avoid duplicate pairs
    GROUP BY p1.category, p2.category
    HAVING COUNT(DISTINCT o.customer_id) >= 5
    ORDER BY customers_bought_both DESC
""")

# Report 8: Customer Acquisition Effectiveness
customer_acquisition_effectiveness_df = spark.sql("""
    SELECT DATE_FORMAT(first_purchase.first_order_date, 'yyyy-MM') AS acquisition_month,
           COUNT(DISTINCT first_purchase.customer_id) AS new_customers_acquired,
           ROUND(SUM(first_purchase.first_order_value), 2) AS total_first_purchase_value,
           ROUND(AVG(first_purchase.first_order_value), 2) AS avg_first_purchase_value,
           COUNT(DISTINCT repeat_customers.customer_id) AS customers_with_repeat_purchase,
           ROUND(COUNT(DISTINCT repeat_customers.customer_id) * 100.0 / COUNT(DISTINCT first_purchase.customer_id), 2) AS repeat_purchase_rate
    FROM (
        SELECT o.customer_id, 
               MIN(o.order_date) AS first_order_date,
               MIN(o.total_amount) AS first_order_value
        FROM orders_with_details o
        GROUP BY o.customer_id
    ) first_purchase
    LEFT JOIN (
        SELECT DISTINCT o.customer_id
        FROM orders_with_details o
        JOIN (
            SELECT customer_id, MIN(order_date) AS first_order_date
            FROM orders_with_details
            GROUP BY customer_id
        ) first_orders ON o.customer_id = first_orders.customer_id
        WHERE o.order_date > first_orders.first_order_date
    ) repeat_customers ON first_purchase.customer_id = repeat_customers.customer_id
    WHERE first_purchase.first_order_date >= DATE_SUB(CURRENT_DATE, 365)
    GROUP BY DATE_FORMAT(first_purchase.first_order_date, 'yyyy-MM')
    ORDER BY acquisition_month DESC
""")

# Function to write DataFrame to S3 in CSV format if not empty
def write_df_to_s3_csv(df, path, report_name):
    try:
        if df.count() > 0:
            df.write.mode("overwrite").option("header", "true").csv(path)
            print(f"✅ {report_name} written to {path} in CSV format. Row count: {df.count()}")
        else:
            print(f"⚠️ {report_name} DataFrame is empty. Not writing to {path}")
    except Exception as e:
        print(f"❌ Error writing {report_name} to {path}: {str(e)}")

# Write streamlined reports to S3 in CSV format
print("🚀 Starting Customer 360 Streamlined Analytics Export...")

write_df_to_s3_csv(executive_customer_summary_df, f"s3a://{s3_bucket}/customer360_streamlined/executive_customer_summary", "Executive Customer Summary")
write_df_to_s3_csv(regional_performance_df, f"s3a://{s3_bucket}/customer360_streamlined/regional_performance", "Regional Performance")
write_df_to_s3_csv(category_performance_dashboard_df, f"s3a://{s3_bucket}/customer360_streamlined/category_performance_dashboard", "Category Performance Dashboard")
write_df_to_s3_csv(retention_risk_assessment_df, f"s3a://{s3_bucket}/customer360_streamlined/retention_risk_assessment", "Retention Risk Assessment")
write_df_to_s3_csv(monthly_revenue_trends_df, f"s3a://{s3_bucket}/customer360_streamlined/monthly_revenue_trends", "Monthly Revenue Trends")
write_df_to_s3_csv(top_customers_by_location_df, f"s3a://{s3_bucket}/customer360_streamlined/top_customers_by_location", "Top Customers by Location")
write_df_to_s3_csv(category_cross_purchase_df, f"s3a://{s3_bucket}/customer360_streamlined/category_cross_purchase", "Category Cross-Purchase Analysis")
write_df_to_s3_csv(customer_acquisition_effectiveness_df, f"s3a://{s3_bucket}/customer360_streamlined/customer_acquisition_effectiveness", "Customer Acquisition Effectiveness")

print("✨ Customer 360 Streamlined Analytics Export Complete!")
print(f"📊 Generated 8 streamlined reports for actionable customer insights")

spark.stop()