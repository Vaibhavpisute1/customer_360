from pyspark.sql import SparkSession

# Create a SparkSession
spark = SparkSession.builder \
    .appName("Customer360SparkSQLTransformationAndWriteToS3") \
    .enableHiveSupport() \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
    .getOrCreate()

# Define S3 bucket
s3_bucket = "customer360datawarehouse"

# Create Hive database if it doesn't exist
spark.sql("CREATE DATABASE IF NOT EXISTS customer360")

# Load data from Hive
spark.sql("USE customer360")

# Transformations and report generation for Customer-360 Analytics

# Transformation 1: Create Full Name and Enhanced Customer Profiles
spark.sql("""
    CREATE OR REPLACE VIEW customers_enriched AS
    SELECT *,
           CONCAT(first_name, ' ', last_name) AS full_name,
           UPPER(CONCAT(SUBSTR(first_name, 1, 1), SUBSTR(last_name, 1, 1))) AS initials,
           DATEDIFF(CURRENT_DATE, date_of_birth) / 365.25 AS age,
           DATEDIFF(CURRENT_DATE, registration_date) AS customer_tenure_days,
           CASE 
               WHEN DATEDIFF(CURRENT_DATE, date_of_birth) / 365.25 BETWEEN 18 AND 25 THEN 'Gen Z'
               WHEN DATEDIFF(CURRENT_DATE, date_of_birth) / 365.25 BETWEEN 26 AND 41 THEN 'Millennials'
               WHEN DATEDIFF(CURRENT_DATE, date_of_birth) / 365.25 BETWEEN 42 AND 57 THEN 'Gen X'
               WHEN DATEDIFF(CURRENT_DATE, date_of_birth) / 365.25 BETWEEN 58 AND 76 THEN 'Baby Boomers'
               ELSE 'Silent Generation'
           END AS generation_cohort,
           SPLIT(email, '@')[1] AS email_domain
    FROM customers
""")

# Transformation 2: Enhanced Product Information with Categories
spark.sql("""
    CREATE OR REPLACE VIEW products_enriched AS
    SELECT *,
           CASE 
               WHEN price <= 50 THEN 'Budget'
               WHEN price BETWEEN 51 AND 200 THEN 'Mid-Range'
               WHEN price BETWEEN 201 AND 500 THEN 'Premium'
               ELSE 'Luxury'
           END AS price_tier,
           ROUND(price * 0.7, 2) AS cost_price,
           ROUND(price * 0.3, 2) AS profit_margin,
           CASE 
               WHEN category IN ('Electronics', 'Computers', 'Mobile') THEN 'Technology'
               WHEN category IN ('Clothing', 'Shoes', 'Accessories') THEN 'Fashion'
               WHEN category IN ('Books', 'Music', 'Movies') THEN 'Entertainment'
               WHEN category IN ('Home', 'Garden', 'Kitchen') THEN 'Lifestyle'
               ELSE 'General'
           END AS product_group
    FROM products
""")

# Transformation 3: Format Date Columns and Add Order Metrics
spark.sql("""
    CREATE OR REPLACE VIEW orders_with_details AS
    SELECT *,
           DATE_FORMAT(order_date, 'dd-MM-yyyy') AS order_date_formatted,
           DATE_FORMAT(shipped_date, 'dd-MM-yyyy') AS shipped_date_formatted,
           YEAR(order_date) AS order_year,
           MONTH(order_date) AS order_month,
           QUARTER(order_date) AS order_quarter,
           DAYOFWEEK(order_date) AS order_day_of_week,
           CASE 
               WHEN DAYOFWEEK(order_date) IN (1, 7) THEN 'Weekend'
               ELSE 'Weekday'
           END AS order_day_type,
           DATEDIFF(shipped_date, order_date) AS processing_days,
           CASE 
               WHEN order_status = 'Completed' AND DATEDIFF(shipped_date, order_date) <= 2 THEN 'Fast Delivery'
               WHEN order_status = 'Completed' AND DATEDIFF(shipped_date, order_date) <= 5 THEN 'Standard Delivery'
               WHEN order_status = 'Completed' THEN 'Slow Delivery'
               ELSE 'Pending/Cancelled'
           END AS delivery_performance
    FROM orders
""")

# Transformation 4: Calculate Customer Lifetime Value (CLV)
spark.sql("""
    CREATE OR REPLACE VIEW customer_lifetime_value AS
    SELECT customer_id,
           COUNT(DISTINCT order_id) AS total_orders,
           SUM(total_amount) AS total_spent,
           ROUND(AVG(total_amount), 2) AS avg_order_value,
           MIN(order_date) AS first_order_date,
           MAX(order_date) AS last_order_date,
           DATEDIFF(MAX(order_date), MIN(order_date)) AS customer_lifespan_days,
           ROUND(SUM(total_amount) / GREATEST(DATEDIFF(MAX(order_date), MIN(order_date))/365.25, 1), 2) AS annual_clv,
           ROUND(COUNT(DISTINCT order_id) / GREATEST(DATEDIFF(MAX(order_date), MIN(order_date))/365.25, 1), 2) AS annual_order_frequency
    FROM orders_with_details
    GROUP BY customer_id
""")

# Transformation 5: RFM Analysis (Recency, Frequency, Monetary)
spark.sql("""
    CREATE OR REPLACE VIEW customer_rfm_analysis AS
    SELECT c.customer_id,
           c.full_name,
           DATEDIFF(CURRENT_DATE, clv.last_order_date) AS recency_days,
           clv.total_orders AS frequency,
           clv.total_spent AS monetary,
           NTILE(5) OVER (ORDER BY DATEDIFF(CURRENT_DATE, clv.last_order_date) DESC) AS recency_score,
           NTILE(5) OVER (ORDER BY clv.total_orders ASC) AS frequency_score,
           NTILE(5) OVER (ORDER BY clv.total_spent ASC) AS monetary_score,
           CASE 
               WHEN NTILE(5) OVER (ORDER BY DATEDIFF(CURRENT_DATE, clv.last_order_date) DESC) >= 4 
                AND NTILE(5) OVER (ORDER BY clv.total_orders ASC) >= 4 
                AND NTILE(5) OVER (ORDER BY clv.total_spent ASC) >= 4 THEN 'Champions'
               WHEN NTILE(5) OVER (ORDER BY DATEDIFF(CURRENT_DATE, clv.last_order_date) DESC) >= 3 
                AND NTILE(5) OVER (ORDER BY clv.total_orders ASC) >= 3 THEN 'Loyal Customers'
               WHEN NTILE(5) OVER (ORDER BY DATEDIFF(CURRENT_DATE, clv.last_order_date) DESC) >= 3 
                AND NTILE(5) OVER (ORDER BY clv.total_orders ASC) <= 2 THEN 'Potential Loyalists'
               WHEN NTILE(5) OVER (ORDER BY DATEDIFF(CURRENT_DATE, clv.last_order_date) DESC) >= 4 
                AND NTILE(5) OVER (ORDER BY clv.total_orders ASC) <= 2 THEN 'New Customers'
               WHEN NTILE(5) OVER (ORDER BY DATEDIFF(CURRENT_DATE, clv.last_order_date) DESC) <= 2 
                AND NTILE(5) OVER (ORDER BY clv.total_orders ASC) >= 3 THEN 'At Risk'
               WHEN NTILE(5) OVER (ORDER BY DATEDIFF(CURRENT_DATE, clv.last_order_date) DESC) <= 1 
                AND NTILE(5) OVER (ORDER BY clv.total_orders ASC) >= 4 THEN 'Cannot Lose Them'
               ELSE 'Others'
           END AS customer_segment
    FROM customers_enriched c
    JOIN customer_lifetime_value clv ON c.customer_id = clv.customer_id
""")

# Transformation 6: Product Sales Performance Analysis
spark.sql("""
    CREATE OR REPLACE VIEW product_sales_performance AS
    SELECT p.product_id,
           p.product_name,
           p.category,
           p.price_tier,
           p.product_group,
           COUNT(oi.order_item_id) AS total_sales_count,
           SUM(oi.quantity) AS total_quantity_sold,
           SUM(oi.quantity * oi.unit_price) AS total_revenue,
           ROUND(AVG(oi.quantity * oi.unit_price), 2) AS avg_revenue_per_sale,
           COUNT(DISTINCT oi.order_id) AS unique_orders,
           COUNT(DISTINCT o.customer_id) AS unique_customers,
           ROUND(SUM(oi.quantity * oi.unit_price) / COUNT(DISTINCT o.customer_id), 2) AS revenue_per_customer
    FROM products_enriched p
    JOIN order_items oi ON p.product_id = oi.product_id
    JOIN orders_with_details o ON oi.order_id = o.order_id
    GROUP BY p.product_id, p.product_name, p.category, p.price_tier, p.product_group
""")

# Transformation 7: Geographic Performance Metrics
spark.sql("""
    CREATE OR REPLACE VIEW geographic_performance AS
    SELECT c.state,
           c.city,
           COUNT(DISTINCT c.customer_id) AS total_customers,
           COUNT(DISTINCT o.order_id) AS total_orders,
           SUM(o.total_amount) AS total_revenue,
           ROUND(AVG(o.total_amount), 2) AS avg_order_value,
           ROUND(SUM(o.total_amount) / COUNT(DISTINCT c.customer_id), 2) AS revenue_per_customer,
           ROUND(COUNT(DISTINCT o.order_id) * 1.0 / COUNT(DISTINCT c.customer_id), 2) AS orders_per_customer,
           COUNT(DISTINCT CASE WHEN o.order_date >= DATE_SUB(CURRENT_DATE, 90) THEN c.customer_id END) AS active_customers_90days
    FROM customers_enriched c
    LEFT JOIN orders_with_details o ON c.customer_id = o.customer_id
    GROUP BY c.state, c.city
""")

# Transformation 8: Seasonal Purchase Patterns
spark.sql("""
    CREATE OR REPLACE VIEW seasonal_purchase_patterns AS
    SELECT order_year,
           order_quarter,
           order_month,
           CASE 
               WHEN order_month IN (12, 1, 2) THEN 'Winter'
               WHEN order_month IN (3, 4, 5) THEN 'Spring'
               WHEN order_month IN (6, 7, 8) THEN 'Summer'
               ELSE 'Fall'
           END AS season,
           COUNT(DISTINCT order_id) AS total_orders,
           SUM(total_amount) AS total_revenue,
           COUNT(DISTINCT customer_id) AS unique_customers,
           ROUND(AVG(total_amount), 2) AS avg_order_value,
           COUNT(DISTINCT CASE WHEN order_day_type = 'Weekend' THEN order_id END) AS weekend_orders,
           COUNT(DISTINCT CASE WHEN order_day_type = 'Weekday' THEN order_id END) AS weekday_orders
    FROM orders_with_details
    GROUP BY order_year, order_quarter, order_month,
             CASE 
                 WHEN order_month IN (12, 1, 2) THEN 'Winter'
                 WHEN order_month IN (3, 4, 5) THEN 'Spring'
                 WHEN order_month IN (6, 7, 8) THEN 'Summer'
                 ELSE 'Fall'
             END
""")

# Transformation 9: Customer Churn Risk Analysis
spark.sql("""
    CREATE OR REPLACE VIEW customer_churn_risk AS
    SELECT c.customer_id,
           c.full_name,
           c.email,
           clv.last_order_date,
           DATEDIFF(CURRENT_DATE, clv.last_order_date) AS days_since_last_order,
           clv.total_orders,
           clv.total_spent,
           ROUND(clv.total_spent / clv.total_orders, 2) AS avg_order_value,
           CASE 
               WHEN DATEDIFF(CURRENT_DATE, clv.last_order_date) > 365 THEN 'High Risk'
               WHEN DATEDIFF(CURRENT_DATE, clv.last_order_date) > 180 THEN 'Medium Risk'
               WHEN DATEDIFF(CURRENT_DATE, clv.last_order_date) > 90 THEN 'Low Risk'
               ELSE 'Active'
           END AS churn_risk_level,
           CASE 
               WHEN clv.total_spent >= 1000 THEN 'High Value'
               WHEN clv.total_spent >= 500 THEN 'Medium Value'
               ELSE 'Low Value'
           END AS customer_value_tier
    FROM customers_enriched c
    JOIN customer_lifetime_value clv ON c.customer_id = clv.customer_id
""")

# Transformation 10: Product Affinity Analysis (Market Basket Analysis)
spark.sql("""
    CREATE OR REPLACE VIEW product_affinity_matrix AS
    SELECT p1.product_name AS product_a,
           p2.product_name AS product_b,
           p1.category AS category_a,
           p2.category AS category_b,
           COUNT(*) AS co_occurrence_count,
           ROUND(COUNT(*) * 100.0 / total_orders.total, 2) AS affinity_percentage,
           ROUND(AVG(o.total_amount), 2) AS avg_basket_value
    FROM order_items oi1
    JOIN order_items oi2 ON oi1.order_id = oi2.order_id AND oi1.product_id < oi2.product_id
    JOIN products_enriched p1 ON oi1.product_id = p1.product_id
    JOIN products_enriched p2 ON oi2.product_id = p2.product_id
    JOIN orders_with_details o ON oi1.order_id = o.order_id
    CROSS JOIN (SELECT COUNT(DISTINCT order_id) as total FROM orders_with_details) total_orders
    GROUP BY p1.product_name, p2.product_name, p1.category, p2.category, total_orders.total
    HAVING COUNT(*) >= 10
""")

# Transformation 11: Customer Age Demographics Analysis
spark.sql("""
    CREATE OR REPLACE VIEW customer_demographics_analysis AS
    SELECT c.generation_cohort,
           c.gender,
           COUNT(DISTINCT c.customer_id) AS customer_count,
           ROUND(AVG(c.age), 1) AS avg_age,
           SUM(clv.total_spent) AS total_revenue,
           ROUND(AVG(clv.total_spent), 2) AS avg_clv,
           ROUND(AVG(clv.total_orders), 2) AS avg_orders_per_customer,
           COUNT(DISTINCT CASE WHEN cr.churn_risk_level = 'Active' THEN c.customer_id END) AS active_customers,
           ROUND(COUNT(DISTINCT CASE WHEN cr.churn_risk_level = 'Active' THEN c.customer_id END) * 100.0 / COUNT(DISTINCT c.customer_id), 2) AS active_percentage
    FROM customers_enriched c
    JOIN customer_lifetime_value clv ON c.customer_id = clv.customer_id
    JOIN customer_churn_risk cr ON c.customer_id = cr.customer_id
    GROUP BY c.generation_cohort, c.gender
""")

# Transformation 12: Category Cross-Sell Analysis
spark.sql("""
    CREATE OR REPLACE VIEW category_cross_sell_analysis AS
    SELECT primary_cat.category AS primary_category,
           cross_cat.category AS cross_sell_category,
           COUNT(DISTINCT basket.order_id) AS co_occurrence_orders,
           ROUND(AVG(basket.basket_size), 2) AS avg_basket_size,
           ROUND(AVG(basket.total_amount), 2) AS avg_order_value,
           ROUND(COUNT(DISTINCT basket.order_id) * 100.0 / primary_orders.total, 2) AS cross_sell_rate
    FROM (
        SELECT oi1.order_id, 
               oi1.product_id AS primary_product,
               oi2.product_id AS cross_product,
               COUNT(*) AS basket_size,
               SUM(oi1.quantity * oi1.unit_price + oi2.quantity * oi2.unit_price) AS total_amount
        FROM order_items oi1
        JOIN order_items oi2 ON oi1.order_id = oi2.order_id AND oi1.product_id != oi2.product_id
        GROUP BY oi1.order_id, oi1.product_id, oi2.product_id
    ) basket
    JOIN products_enriched primary_cat ON basket.primary_product = primary_cat.product_id
    JOIN products_enriched cross_cat ON basket.cross_product = cross_cat.product_id
    JOIN (
        SELECT p.category, COUNT(DISTINCT oi.order_id) as total
        FROM products_enriched p
        JOIN order_items oi ON p.product_id = oi.product_id
        GROUP BY p.category
    ) primary_orders ON primary_cat.category = primary_orders.category
    WHERE primary_cat.category != cross_cat.category
    GROUP BY primary_cat.category, cross_cat.category, primary_orders.total
    HAVING COUNT(DISTINCT basket.order_id) >= 20
""")

# Transformation 13: Customer Journey Touchpoint Analysis
spark.sql("""
    CREATE OR REPLACE VIEW customer_journey_analysis AS
    SELECT c.customer_id,
           c.full_name,
           c.registration_date,
           clv.first_order_date,
           DATEDIFF(clv.first_order_date, c.registration_date) AS days_to_first_purchase,
           clv.total_orders,
           CASE 
               WHEN DATEDIFF(clv.first_order_date, c.registration_date) = 0 THEN 'Immediate Converter'
               WHEN DATEDIFF(clv.first_order_date, c.registration_date) <= 7 THEN 'Quick Converter'
               WHEN DATEDIFF(clv.first_order_date, c.registration_date) <= 30 THEN 'Standard Converter'
               WHEN DATEDIFF(clv.first_order_date, c.registration_date) <= 90 THEN 'Slow Converter'
               ELSE 'Very Slow Converter'
           END AS conversion_speed,
           ROUND(clv.customer_lifespan_days / GREATEST(clv.total_orders - 1, 1), 2) AS avg_days_between_orders
    FROM customers_enriched c
    JOIN customer_lifetime_value clv ON c.customer_id = clv.customer_id
""")

# Transformation 14: Advanced Customer Segmentation
spark.sql("""
    CREATE OR REPLACE VIEW advanced_customer_segmentation AS
    SELECT c.customer_id,
           c.full_name,
           c.generation_cohort,
           rfm.customer_segment AS rfm_segment,
           cr.churn_risk_level,
           cr.customer_value_tier,
           CASE 
               WHEN rfm.customer_segment IN ('Champions', 'Loyal Customers') AND cr.customer_value_tier = 'High Value' THEN 'VIP'
               WHEN rfm.customer_segment IN ('Champions', 'Loyal Customers') THEN 'Premium'
               WHEN rfm.customer_segment = 'Potential Loyalists' AND cr.customer_value_tier IN ('High Value', 'Medium Value') THEN 'Growth Opportunity'
               WHEN rfm.customer_segment = 'New Customers' THEN 'Welcome Campaign'
               WHEN cr.churn_risk_level IN ('High Risk', 'Medium Risk') AND cr.customer_value_tier = 'High Value' THEN 'Retention Priority'
               WHEN cr.churn_risk_level IN ('High Risk', 'Medium Risk') THEN 'Win Back Campaign'
               ELSE 'Standard'
           END AS marketing_segment,
           clv.total_spent,
           clv.annual_clv
    FROM customers_enriched c
    JOIN customer_rfm_analysis rfm ON c.customer_id = rfm.customer_id
    JOIN customer_churn_risk cr ON c.customer_id = cr.customer_id
    JOIN customer_lifetime_value clv ON c.customer_id = clv.customer_id
""")

# Report 1: Comprehensive Customer 360 Dashboard
spark.sql("""
    CREATE OR REPLACE VIEW customer_360_dashboard AS
    SELECT c.customer_id,
           c.full_name,
           c.email,
           c.city,
           c.state,
           c.generation_cohort,
           acs.marketing_segment,
           acs.rfm_segment,
           cr.churn_risk_level,
           clv.total_orders,
           clv.total_spent,
           clv.avg_order_value,
           clv.annual_clv,
           DATEDIFF(CURRENT_DATE, clv.last_order_date) AS days_since_last_order,
           cja.conversion_speed,
           cja.avg_days_between_orders
    FROM customers_enriched c
    JOIN advanced_customer_segmentation acs ON c.customer_id = acs.customer_id
    JOIN customer_churn_risk cr ON c.customer_id = cr.customer_id
    JOIN customer_lifetime_value clv ON c.customer_id = clv.customer_id
    JOIN customer_journey_analysis cja ON c.customer_id = cja.customer_id
""")

# Report 2: Product Performance Intelligence
spark.sql("""
    CREATE OR REPLACE VIEW product_performance_intelligence AS
    SELECT psp.product_name,
           psp.category,
           psp.price_tier,
           psp.product_group,
           psp.total_quantity_sold,
           psp.total_revenue,
           psp.unique_customers,
           psp.revenue_per_customer,
           RANK() OVER (PARTITION BY psp.category ORDER BY psp.total_revenue DESC) as category_rank,
           pam.product_b AS frequently_bought_with,
           pam.affinity_percentage
    FROM product_sales_performance psp
    LEFT JOIN product_affinity_matrix pam ON psp.product_name = pam.product_a
    WHERE psp.total_revenue > 0
""")

# Report 3: Geographic Business Intelligence
spark.sql("""
    CREATE OR REPLACE VIEW geographic_business_intelligence AS
    SELECT gp.state,
           gp.city,
           gp.total_customers,
           gp.total_orders,
           gp.total_revenue,
           gp.avg_order_value,
           gp.revenue_per_customer,
           gp.active_customers_90days,
           ROUND(gp.active_customers_90days * 100.0 / gp.total_customers, 2) AS customer_retention_rate,
           RANK() OVER (ORDER BY gp.total_revenue DESC) as revenue_rank,
           CASE 
               WHEN gp.revenue_per_customer >= 1000 THEN 'High Performing'
               WHEN gp.revenue_per_customer >= 500 THEN 'Medium Performing'
               ELSE 'Low Performing'
           END AS market_performance
    FROM geographic_performance gp
""")

# Report 4: Seasonal Business Trends
spark.sql("""
    CREATE OR REPLACE VIEW seasonal_business_trends AS
    SELECT spp.order_year,
           spp.season,
           spp.total_orders,
           spp.total_revenue,
           spp.unique_customers,
           spp.avg_order_value,
           LAG(spp.total_revenue) OVER (PARTITION BY spp.season ORDER BY spp.order_year) AS prev_year_revenue,
           ROUND(((spp.total_revenue - LAG(spp.total_revenue) OVER (PARTITION BY spp.season ORDER BY spp.order_year)) / 
                  LAG(spp.total_revenue) OVER (PARTITION BY spp.season ORDER BY spp.order_year)) * 100, 2) AS yoy_growth_percent,
           ROUND(spp.weekend_orders * 100.0 / spp.total_orders, 2) AS weekend_order_percentage
    FROM seasonal_purchase_patterns spp
""")

# Report 5: Customer Retention and Churn Analysis
spark.sql("""
    CREATE OR REPLACE VIEW customer_retention_churn_analysis AS
    SELECT cr.churn_risk_level,
           cr.customer_value_tier,
           COUNT(DISTINCT cr.customer_id) AS customer_count,
           ROUND(AVG(cr.days_since_last_order), 1) AS avg_days_since_last_order,
           SUM(cr.total_spent) AS total_revenue_at_risk,
           ROUND(AVG(cr.total_spent), 2) AS avg_clv,
           ROUND(COUNT(DISTINCT cr.customer_id) * 100.0 / total_customers.total, 2) AS percentage_of_total_customers
    FROM customer_churn_risk cr
    CROSS JOIN (SELECT COUNT(DISTINCT customer_id) as total FROM customer_churn_risk) total_customers
    GROUP BY cr.churn_risk_level, cr.customer_value_tier, total_customers.total
""")

# Show sample results from key reports
print("=== CUSTOMER 360 DASHBOARD SAMPLE ===")
spark.sql("SELECT * FROM customer_360_dashboard LIMIT 10").show(truncate=False)

print("=== PRODUCT PERFORMANCE INTELLIGENCE SAMPLE ===")
spark.sql("SELECT * FROM product_performance_intelligence LIMIT 10").show(truncate=False)

print("=== GEOGRAPHIC BUSINESS INTELLIGENCE SAMPLE ===")
spark.sql("SELECT * FROM geographic_business_intelligence LIMIT 10").show(truncate=False)

print("=== SEASONAL BUSINESS TRENDS SAMPLE ===")
spark.sql("SELECT * FROM seasonal_business_trends LIMIT 10").show(truncate=False)

print("=== CUSTOMER RETENTION ANALYSIS SAMPLE ===")
spark.sql("SELECT * FROM customer_retention_churn_analysis").show(truncate=False)

# Create Hive tables for persistence
spark.sql("CREATE TABLE IF NOT EXISTS customer_360_dashboard_table AS SELECT * FROM customer_360_dashboard")
spark.sql("CREATE TABLE IF NOT EXISTS product_performance_intelligence_table AS SELECT * FROM product_performance_intelligence")
spark.sql("CREATE TABLE IF NOT EXISTS geographic_business_intelligence_table AS SELECT * FROM geographic_business_intelligence")
spark.sql("CREATE TABLE IF NOT EXISTS seasonal_business_trends_table AS SELECT * FROM seasonal_business_trends")
spark.sql("CREATE TABLE IF NOT EXISTS customer_retention_churn_analysis_table AS SELECT * FROM customer_retention_churn_analysis")

# Convert to DataFrames for S3 export
customer_360_dashboard_df = spark.sql("SELECT * FROM customer_360_dashboard")
product_performance_intelligence_df = spark.sql("SELECT * FROM product_performance_intelligence")
geographic_business_intelligence_df = spark.sql("SELECT * FROM geographic_business_intelligence")
seasonal_business_trends_df = spark.sql("SELECT * FROM seasonal_business_trends")
customer_retention_churn_analysis_df = spark.sql("SELECT * FROM customer_retention_churn_analysis")

# Additional analytical reports
rfm_segment_analysis_df = spark.sql("SELECT * FROM customer_rfm_analysis")
product_affinity_matrix_df = spark.sql("SELECT * FROM product_affinity_matrix")
category_cross_sell_analysis_df = spark.sql("SELECT * FROM category_cross_sell_analysis")
customer_journey_analysis_df = spark.sql("SELECT * FROM customer_journey_analysis")
demographics_analysis_df = spark.sql("SELECT * FROM customer_demographics_analysis")

# Function to write DataFrame to S3 if not empty
def write_df_to_s3(df, path):
    if df.count() > 0:
        df.write.mode("overwrite").csv(path)
        print(f"✅ DataFrame written to {path}. Rows: {df.count()}")
    else:
        print(f"⚠️ DataFrame is empty. Not writing to {path}")

# Write all comprehensive reports to S3
print("🚀 Writing Customer 360 Analytics Reports to S3...")

write_df_to_s3(customer_360_dashboard_df, f"s3a://{s3_bucket}/customer360_reports/customer_360_dashboard")
write_df_to_s3(product_performance_intelligence_df, f"s3a://{s3_bucket}/customer360_reports/product_performance_intelligence")
write_df_to_s3(geographic_business_intelligence_df, f"s3a://{s3_bucket}/customer360_reports/geographic_business_intelligence")
write_df_to_s3(seasonal_business_trends_df, f"s3a://{s3_bucket}/customer360_reports/seasonal_business_trends")
write_df_to_s3(customer_retention_churn_analysis_df, f"s3a://{s3_bucket}/customer360_reports/customer_retention_churn_analysis")

# Write analytical deep-dive reports
write_df_to_s3(rfm_segment_analysis_df, f"s3a://{s3_bucket}/customer360_analytics/rfm_segment_analysis")
write_df_to_s3(product_affinity_matrix_df, f"s3a://{s3_bucket}/customer360_analytics/product_affinity_matrix")
write_df_to_s3(category_cross_sell_analysis_df, f"s3a://{s3_bucket}/customer360_analytics/category_cross_sell_analysis")
write_df_to_s3(customer_journey_analysis_df, f"s3a://{s3_bucket}/customer360_analytics/customer_journey_analysis")
write_df_to_s3(demographics_analysis_df, f"s3a://{s3_bucket}/customer360_analytics/demographics_analysis")

# Write enhanced transformation views to S3
customers_enriched_df = spark.sql("SELECT * FROM customers_enriched")
products_enriched_df = spark.sql("SELECT * FROM products_enriched")
orders_with_details_df = spark.sql("SELECT * FROM orders_with_details")
customer_lifetime_value_df = spark.sql("SELECT * FROM customer_lifetime_value")
advanced_customer_segmentation_df = spark.sql("SELECT * FROM advanced_customer_segmentation")

print("📊 Writing Enhanced Data Views to S3...")

write_df_to_s3(customers_enriched_df, f"s3a://{s3_bucket}/customer360_data/customers_enriched")
write_df_to_s3(products_enriched_df, f"s3a://{s3_bucket}/customer360_data/products_enriched")
write_df_to_s3(orders_with_details_df, f"s3a://{s3_bucket}/customer360_data/orders_with_details")
write_df_to_s3(customer_lifetime_value_df, f"s3a://{s3_bucket}/customer360_data/customer_lifetime_value")
write_df_to_s3(advanced_customer_segmentation_df, f"s3a://{s3_bucket}/customer360_data/advanced_customer_segmentation")

# Additional Performance and Quality Reports
print("📈 Creating Advanced Performance Reports...")

# Report 6: Monthly Revenue Trend Analysis
spark.sql("""
    CREATE OR REPLACE VIEW monthly_revenue_trends AS
    SELECT DATE_FORMAT(order_date, 'yyyy-MM') AS revenue_month,
           COUNT(DISTINCT order_id) AS total_orders,
           COUNT(DISTINCT customer_id) AS unique_customers,
           SUM(total_amount) AS monthly_revenue,
           ROUND(AVG(total_amount), 2) AS avg_order_value,
           LAG(SUM(total_amount)) OVER (ORDER BY DATE_FORMAT(order_date, 'yyyy-MM')) AS prev_month_revenue,
           ROUND(((SUM(total_amount) - LAG(SUM(total_amount)) OVER (ORDER BY DATE_FORMAT(order_date, 'yyyy-MM'))) /
                  LAG(SUM(total_amount)) OVER (ORDER BY DATE_FORMAT(order_date, 'yyyy-MM'))) * 100, 2) AS mom_growth_percent,
           ROUND(SUM(total_amount) / COUNT(DISTINCT customer_id), 2) AS revenue_per_customer
    FROM orders_with_details
    WHERE order_status = 'Completed'
    GROUP BY DATE_FORMAT(order_date, 'yyyy-MM')
    ORDER BY revenue_month
""")

# Report 7: Customer Acquisition and Retention Metrics
spark.sql("""
    CREATE OR REPLACE VIEW customer_acquisition_retention AS
    SELECT DATE_FORMAT(c.registration_date, 'yyyy-MM') AS acquisition_month,
           COUNT(DISTINCT c.customer_id) AS new_customers,
           COUNT(DISTINCT CASE WHEN clv.total_orders > 1 THEN c.customer_id END) AS retained_customers,
           ROUND(COUNT(DISTINCT CASE WHEN clv.total_orders > 1 THEN c.customer_id END) * 100.0 / 
                 COUNT(DISTINCT c.customer_id), 2) AS retention_rate,
           ROUND(AVG(cja.days_to_first_purchase), 2) AS avg_days_to_first_purchase,
           ROUND(AVG(clv.total_spent), 2) AS avg_customer_value,
           COUNT(DISTINCT CASE WHEN cr.churn_risk_level = 'Active' THEN c.customer_id END) AS currently_active
    FROM customers_enriched c
    JOIN customer_lifetime_value clv ON c.customer_id = clv.customer_id
    JOIN customer_journey_analysis cja ON c.customer_id = cja.customer_id
    JOIN customer_churn_risk cr ON c.customer_id = cr.customer_id
    GROUP BY DATE_FORMAT(c.registration_date, 'yyyy-MM')
    ORDER BY acquisition_month
""")

# Report 8: Product Category Performance Deep Dive
spark.sql("""
    CREATE OR REPLACE VIEW category_performance_deep_dive AS
    SELECT p.category,
           p.product_group,
           COUNT(DISTINCT p.product_id) AS total_products,
           SUM(psp.total_quantity_sold) AS total_units_sold,
           SUM(psp.total_revenue) AS total_category_revenue,
           ROUND(AVG(p.price), 2) AS avg_product_price,
           COUNT(DISTINCT psp.unique_customers) AS unique_buyers,
           ROUND(SUM(psp.total_revenue) / COUNT(DISTINCT psp.unique_customers), 2) AS revenue_per_buyer,
           RANK() OVER (ORDER BY SUM(psp.total_revenue) DESC) AS category_revenue_rank,
           ROUND(SUM(psp.total_revenue) * 100.0 / total_revenue.total, 2) AS revenue_share_percent
    FROM products_enriched p
    JOIN product_sales_performance psp ON p.product_id = psp.product_id
    CROSS JOIN (SELECT SUM(total_revenue) as total FROM product_sales_performance) total_revenue
    GROUP BY p.category, p.product_group, total_revenue.total
    ORDER BY total_category_revenue DESC
""")

# Report 9: Customer Cohort Analysis
spark.sql("""
    CREATE OR REPLACE VIEW customer_cohort_analysis AS
    SELECT DATE_FORMAT(c.registration_date, 'yyyy-MM') AS cohort_month,
           c.generation_cohort,
           COUNT(DISTINCT c.customer_id) AS cohort_size,
           ROUND(AVG(clv.total_spent), 2) AS avg_ltv,
           ROUND(AVG(clv.total_orders), 2) AS avg_orders_per_customer,
           ROUND(AVG(DATEDIFF(clv.last_order_date, c.registration_date)), 2) AS avg_customer_lifespan_days,
           COUNT(DISTINCT CASE WHEN cr.churn_risk_level = 'Active' THEN c.customer_id END) AS active_customers,
           ROUND(COUNT(DISTINCT CASE WHEN cr.churn_risk_level = 'Active' THEN c.customer_id END) * 100.0 / 
                 COUNT(DISTINCT c.customer_id), 2) AS cohort_retention_rate
    FROM customers_enriched c
    JOIN customer_lifetime_value clv ON c.customer_id = clv.customer_id
    JOIN customer_churn_risk cr ON c.customer_id = cr.customer_id
    GROUP BY DATE_FORMAT(c.registration_date, 'yyyy-MM'), c.generation_cohort
    ORDER BY cohort_month, c.generation_cohort
""")

# Report 10: Delivery Performance Analytics
spark.sql("""
    CREATE OR REPLACE VIEW delivery_performance_analytics AS
    SELECT o.delivery_performance,
           COUNT(DISTINCT o.order_id) AS total_orders,
           ROUND(AVG(o.processing_days), 2) AS avg_processing_days,
           ROUND(AVG(o.total_amount), 2) AS avg_order_value,
           COUNT(DISTINCT o.customer_id) AS unique_customers,
           ROUND(COUNT(DISTINCT o.order_id) * 100.0 / total_orders.total, 2) AS delivery_performance_percent,
           COUNT(DISTINCT CASE WHEN o.order_day_type = 'Weekend' THEN o.order_id END) AS weekend_orders,
           COUNT(DISTINCT CASE WHEN o.order_day_type = 'Weekday' THEN o.order_id END) AS weekday_orders
    FROM orders_with_details o
    CROSS JOIN (SELECT COUNT(DISTINCT order_id) as total FROM orders_with_details WHERE order_status = 'Completed') total_orders
    WHERE o.order_status = 'Completed'
    GROUP BY o.delivery_performance, total_orders.total
""")

# Convert additional reports to DataFrames
monthly_revenue_trends_df = spark.sql("SELECT * FROM monthly_revenue_trends")
customer_acquisition_retention_df = spark.sql("SELECT * FROM customer_acquisition_retention")
category_performance_deep_dive_df = spark.sql("SELECT * FROM category_performance_deep_dive")
customer_cohort_analysis_df = spark.sql("SELECT * FROM customer_cohort_analysis")
delivery_performance_analytics_df = spark.sql("SELECT * FROM delivery_performance_analytics")

# Write additional advanced reports to S3
print("📋 Writing Advanced Analytics Reports to S3...")

write_df_to_s3(monthly_revenue_trends_df, f"s3a://{s3_bucket}/customer360_advanced/monthly_revenue_trends")
write_df_to_s3(customer_acquisition_retention_df, f"s3a://{s3_bucket}/customer360_advanced/customer_acquisition_retention")
write_df_to_s3(category_performance_deep_dive_df, f"s3a://{s3_bucket}/customer360_advanced/category_performance_deep_dive")
write_df_to_s3(customer_cohort_analysis_df, f"s3a://{s3_bucket}/customer360_advanced/customer_cohort_analysis")
write_df_to_s3(delivery_performance_analytics_df, f"s3a://{s3_bucket}/customer360_advanced/delivery_performance_analytics")

# Final Summary Report Generation
print("📑 Generating Final Summary Reports...")

# Master Summary Report
spark.sql("""
    CREATE OR REPLACE VIEW master_summary_report AS
    SELECT 'Total Customers' AS metric, 
           CAST(COUNT(DISTINCT customer_id) AS STRING) AS value,
           'customers' AS unit
    FROM customers_enriched
    UNION ALL
    SELECT 'Total Orders' AS metric, 
           CAST(COUNT(DISTINCT order_id) AS STRING) AS value,
           'orders' AS unit
    FROM orders_with_details
    UNION ALL
    SELECT 'Total Revenue' AS metric, 
           CAST(ROUND(SUM(total_amount), 2) AS STRING) AS value,
           'currency' AS unit
    FROM orders_with_details
    WHERE order_status = 'Completed'
    UNION ALL
    SELECT 'Average Order Value' AS metric, 
           CAST(ROUND(AVG(total_amount), 2) AS STRING) AS value,
           'currency' AS unit
    FROM orders_with_details
    WHERE order_status = 'Completed'
    UNION ALL
    SELECT 'Active Customers (90 days)' AS metric, 
           CAST(COUNT(DISTINCT customer_id) AS STRING) AS value,
           'customers' AS unit
    FROM customer_churn_risk
    WHERE churn_risk_level = 'Active'
    UNION ALL
    SELECT 'High Value Customers' AS metric, 
           CAST(COUNT(DISTINCT customer_id) AS STRING) AS value,
           'customers' AS unit
    FROM customer_churn_risk
    WHERE customer_value_tier = 'High Value'
""")

# Show final summary
print("=== MASTER SUMMARY REPORT ===")
spark.sql("SELECT * FROM master_summary_report").show(truncate=False)

# Write master summary to S3
master_summary_df = spark.sql("SELECT * FROM master_summary_report")
write_df_to_s3(master_summary_df, f"s3a://{s3_bucket}/customer360_summary/master_summary_report")

"""
Using the s3a connector for writing Spark DataFrames to S3 is
a best practice that enhances performance, reliability, and compatibility with AWS 
services, making it a preferred choice for big data applications.
"""

print(f"🎉 Customer 360 Spark SQL Transformation and S3 Write Process Complete!")
print(f"📊 All reports and analytics have been successfully written to S3 bucket: {s3_bucket}")
print(f"🔍 Total Views Created: 25+ comprehensive analytical views")
print(f"📈 Reports Generated: 15+ business intelligence reports")
print(f"💾 Data Exports: All DataFrames exported to S3 in CSV format using s3a:// connector")

# Optional: Function to write DataFrame to S3 in Parquet format (commented)
# def write_df_to_s3_parquet(df, path):
#     if df.count() > 0:
#         df.write.mode("overwrite").parquet(path)
#         print(f"✅ DataFrame written to {path} in Parquet format. Rows: {df.count()}")
#     else:
#         print(f"⚠️ DataFrame is empty. Not writing to {path}")

# Create final Hive tables for all major reports (for data persistence in Hive metastore)
spark.sql("CREATE TABLE IF NOT EXISTS monthly_revenue_trends_table AS SELECT * FROM monthly_revenue_trends")
spark.sql("CREATE TABLE IF NOT EXISTS customer_acquisition_retention_table AS SELECT * FROM customer_acquisition_retention")
spark.sql("CREATE TABLE IF NOT EXISTS category_performance_deep_dive_table AS SELECT * FROM category_performance_deep_dive")
spark.sql("CREATE TABLE IF NOT EXISTS customer_cohort_analysis_table AS SELECT * FROM customer_cohort_analysis")
spark.sql("CREATE TABLE IF NOT EXISTS delivery_performance_analytics_table AS SELECT * FROM delivery_performance_analytics")
spark.sql("CREATE TABLE IF NOT EXISTS master_summary_report_table AS SELECT * FROM master_summary_report")

print(f"✅ All Hive tables created successfully in the 'customer360' database")
print(f"🏁 Customer360 Spark Transformation Pipeline Execution Completed Successfully!")