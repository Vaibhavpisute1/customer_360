from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Create a SparkSession
spark = SparkSession.builder \
    .appName("Customer360ComprehensiveAnalytics") \
    .enableHiveSupport() \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .getOrCreate()

# Define S3 bucket
s3_bucket = "customer360datawarehouse"

# Load data from Hive
spark.sql("USE customer360")

# ==================== ADVANCED TRANSFORMATIONS ====================

# Transformation 1: Calculate Customer Lifetime Value (CLV)
spark.sql("""
    CREATE OR REPLACE VIEW customer_lifetime_value AS
    SELECT c.customer_id,
           c.customer_name,
           ROUND(SUM(o.total_amount), 2) AS total_spent,
           COUNT(DISTINCT o.order_id) AS total_orders,
           ROUND(AVG(o.total_amount), 2) AS avg_order_value,
           DATEDIFF(CURRENT_DATE, MIN(o.order_date)) AS customer_tenure_days,
           ROUND(SUM(o.total_amount) / GREATEST(DATEDIFF(CURRENT_DATE, MIN(o.order_date))/365.25, 1), 2) AS annual_clv
    FROM customers_enriched c
    JOIN orders_with_details o ON c.customer_id = o.customer_id
    GROUP BY c.customer_id, c.customer_name
""")

# Transformation 2: Customer Segmentation using RFM Analysis
spark.sql("""
    CREATE OR REPLACE VIEW customer_rfm_analysis AS
    SELECT customer_id,
           customer_name,
           DATEDIFF(CURRENT_DATE, last_order_date) AS recency_days,
           total_orders AS frequency,
           total_spent AS monetary,
           CASE 
               WHEN DATEDIFF(CURRENT_DATE, last_order_date) <= 30 AND total_orders >= 5 AND total_spent >= 1000 THEN 'Champions'
               WHEN DATEDIFF(CURRENT_DATE, last_order_date) <= 60 AND total_orders >= 3 AND total_spent >= 500 THEN 'Loyal Customers'
               WHEN DATEDIFF(CURRENT_DATE, last_order_date) <= 90 AND total_orders >= 2 THEN 'Potential Loyalists'
               WHEN DATEDIFF(CURRENT_DATE, last_order_date) <= 180 AND total_orders = 1 AND total_spent >= 200 THEN 'New Customers'
               WHEN DATEDIFF(CURRENT_DATE, last_order_date) > 180 AND total_orders >= 3 THEN 'At Risk'
               WHEN DATEDIFF(CURRENT_DATE, last_order_date) > 365 THEN 'Cannot Lose Them'
               ELSE 'Others'
           END AS customer_segment
    FROM (
        SELECT c.customer_id,
               c.customer_name,
               MAX(o.order_date) AS last_order_date,
               COUNT(o.order_id) AS total_orders,
               SUM(o.total_amount) AS total_spent
        FROM customers_enriched c
        JOIN orders_with_details o ON c.customer_id = o.customer_id
        GROUP BY c.customer_id, c.customer_name
    ) customer_metrics
""")

# Transformation 3: Product Affinity Analysis
spark.sql("""
    CREATE OR REPLACE VIEW product_affinity_matrix AS
    SELECT p1.product_name AS product_a,
           p2.product_name AS product_b,
           COUNT(*) AS co_occurrence_count,
           ROUND(COUNT(*) * 100.0 / total_orders.total, 2) AS affinity_percentage
    FROM order_items oi1
    JOIN order_items oi2 ON oi1.order_id = oi2.order_id AND oi1.product_id < oi2.product_id
    JOIN products_enriched p1 ON oi1.product_id = p1.product_id
    JOIN products_enriched p2 ON oi2.product_id = p2.product_id
    CROSS JOIN (SELECT COUNT(DISTINCT order_id) as total FROM orders_with_details) total_orders
    GROUP BY p1.product_name, p2.product_name, total_orders.total
    HAVING COUNT(*) >= 5
    ORDER BY affinity_percentage DESC
""")

# Transformation 4: Customer Churn Risk Prediction
spark.sql("""
    CREATE OR REPLACE VIEW customer_churn_risk AS
    SELECT c.customer_id,
           c.customer_name,
           DATEDIFF(CURRENT_DATE, MAX(o.order_date)) AS days_since_last_order,
           COUNT(o.order_id) AS total_orders,
           ROUND(AVG(DATEDIFF(o.order_date, LAG(o.order_date) OVER (PARTITION BY c.customer_id ORDER BY o.order_date))), 2) AS avg_order_interval,
           CASE 
               WHEN DATEDIFF(CURRENT_DATE, MAX(o.order_date)) > 365 THEN 'High Risk'
               WHEN DATEDIFF(CURRENT_DATE, MAX(o.order_date)) > 180 THEN 'Medium Risk'
               WHEN DATEDIFF(CURRENT_DATE, MAX(o.order_date)) > 90 THEN 'Low Risk'
               ELSE 'Active'
           END AS churn_risk_level
    FROM customers_enriched c
    LEFT JOIN orders_with_details o ON c.customer_id = o.customer_id
    GROUP BY c.customer_id, c.customer_name
""")

# Transformation 5: Geographic Performance Analysis
spark.sql("""
    CREATE OR REPLACE VIEW geographic_performance AS
    SELECT c.state,
           c.city,
           COUNT(DISTINCT c.customer_id) AS total_customers,
           COUNT(DISTINCT o.order_id) AS total_orders,
           ROUND(SUM(o.total_amount), 2) AS total_revenue,
           ROUND(AVG(o.total_amount), 2) AS avg_order_value,
           ROUND(SUM(o.total_amount) / COUNT(DISTINCT c.customer_id), 2) AS revenue_per_customer,
           ROUND(COUNT(DISTINCT o.order_id) * 100.0 / COUNT(DISTINCT c.customer_id), 2) AS orders_per_customer
    FROM customers_enriched c
    LEFT JOIN orders_with_details o ON c.customer_id = o.customer_id
    GROUP BY c.state, c.city
    ORDER BY total_revenue DESC
""")

# Transformation 6: Seasonal Purchase Patterns
spark.sql("""
    CREATE OR REPLACE VIEW seasonal_purchase_patterns AS
    SELECT YEAR(o.order_date) AS order_year,
           QUARTER(o.order_date) AS order_quarter,
           MONTH(o.order_date) AS order_month,
           CASE 
               WHEN MONTH(o.order_date) IN (12, 1, 2) THEN 'Winter'
               WHEN MONTH(o.order_date) IN (3, 4, 5) THEN 'Spring'
               WHEN MONTH(o.order_date) IN (6, 7, 8) THEN 'Summer'
               ELSE 'Fall'
           END AS season,
           COUNT(DISTINCT o.order_id) AS total_orders,
           ROUND(SUM(o.total_amount), 2) AS total_revenue,
           COUNT(DISTINCT o.customer_id) AS unique_customers,
           ROUND(AVG(o.total_amount), 2) AS avg_order_value
    FROM orders_with_details o
    GROUP BY YEAR(o.order_date), QUARTER(o.order_date), MONTH(o.order_date), 
             CASE 
                 WHEN MONTH(o.order_date) IN (12, 1, 2) THEN 'Winter'
                 WHEN MONTH(o.order_date) IN (3, 4, 5) THEN 'Spring'
                 WHEN MONTH(o.order_date) IN (6, 7, 8) THEN 'Summer'
                 ELSE 'Fall'
             END
    ORDER BY order_year DESC, order_quarter DESC
""")

# Transformation 7: Customer Age Cohort Analysis
spark.sql("""
    CREATE OR REPLACE VIEW customer_age_cohorts AS
    SELECT CASE 
               WHEN age BETWEEN 18 AND 25 THEN '18-25'
               WHEN age BETWEEN 26 AND 35 THEN '26-35'
               WHEN age BETWEEN 36 AND 45 THEN '36-45'
               WHEN age BETWEEN 46 AND 55 THEN '46-55'
               WHEN age BETWEEN 56 AND 65 THEN '56-65'
               ELSE '65+'
           END AS age_group,
           c.gender,
           COUNT(DISTINCT c.customer_id) AS customer_count,
           ROUND(SUM(clv.total_spent), 2) AS total_revenue,
           ROUND(AVG(clv.total_spent), 2) AS avg_clv,
           ROUND(AVG(clv.total_orders), 2) AS avg_orders_per_customer
    FROM customers_enriched c
    JOIN customer_lifetime_value clv ON c.customer_id = clv.customer_id
    GROUP BY CASE 
                 WHEN age BETWEEN 18 AND 25 THEN '18-25'
                 WHEN age BETWEEN 26 AND 35 THEN '26-35'
                 WHEN age BETWEEN 36 AND 45 THEN '36-45'
                 WHEN age BETWEEN 46 AND 55 THEN '46-55'
                 WHEN age BETWEEN 56 AND 65 THEN '56-65'
                 ELSE '65+'
             END, c.gender
    ORDER BY total_revenue DESC
""")

# Transformation 8: Product Category Performance Metrics
spark.sql("""
    CREATE OR REPLACE VIEW category_performance_metrics AS
    SELECT p.category,
           COUNT(DISTINCT p.product_id) AS total_products,
           COUNT(DISTINCT oi.order_id) AS total_orders,
           SUM(oi.quantity) AS total_quantity_sold,
           ROUND(SUM(oi.price * oi.quantity), 2) AS total_revenue,
           ROUND(AVG(oi.price), 2) AS avg_product_price,
           ROUND(SUM(oi.price * oi.quantity) / COUNT(DISTINCT oi.order_id), 2) AS revenue_per_order,
           COUNT(DISTINCT oi.customer_id) AS unique_customers
    FROM products_enriched p
    JOIN order_items oi ON p.product_id = oi.product_id
    GROUP BY p.category
    ORDER BY total_revenue DESC
""")

# Transformation 9: Customer Purchase Frequency Analysis
spark.sql("""
    CREATE OR REPLACE VIEW purchase_frequency_analysis AS
    SELECT c.customer_id,
           c.customer_name,
           COUNT(o.order_id) AS total_orders,
           DATEDIFF(MAX(o.order_date), MIN(o.order_date)) AS customer_lifespan_days,
           CASE 
               WHEN COUNT(o.order_id) = 1 THEN 'One-time Buyer'
               WHEN COUNT(o.order_id) BETWEEN 2 AND 3 THEN 'Occasional Buyer'
               WHEN COUNT(o.order_id) BETWEEN 4 AND 10 THEN 'Regular Buyer'
               ELSE 'Frequent Buyer'
           END AS purchase_frequency_segment,
           ROUND(DATEDIFF(MAX(o.order_date), MIN(o.order_date)) / GREATEST(COUNT(o.order_id) - 1, 1), 2) AS avg_days_between_orders
    FROM customers_enriched c
    LEFT JOIN orders_with_details o ON c.customer_id = o.customer_id
    GROUP BY c.customer_id, c.customer_name
""")

# Transformation 10: High-Value Customer Identification
spark.sql("""
    CREATE OR REPLACE VIEW high_value_customers AS
    SELECT c.customer_id,
           c.customer_name,
           c.email,
           c.phone,
           clv.total_spent,
           clv.total_orders,
           clv.annual_clv,
           rfm.customer_segment,
           CASE 
               WHEN clv.total_spent >= 5000 AND clv.total_orders >= 10 THEN 'VIP'
               WHEN clv.total_spent >= 2000 AND clv.total_orders >= 5 THEN 'Premium'
               WHEN clv.total_spent >= 1000 THEN 'Gold'
               ELSE 'Standard'
           END AS customer_tier
    FROM customers_enriched c
    JOIN customer_lifetime_value clv ON c.customer_id = clv.customer_id
    JOIN customer_rfm_analysis rfm ON c.customer_id = rfm.customer_id
    WHERE clv.total_spent >= 1000
    ORDER BY clv.total_spent DESC
""")

# ==================== COMPREHENSIVE REPORTS ====================

# Report 1: Customer 360 Dashboard
customer_360_dashboard_df = spark.sql("""
    SELECT c.customer_id,
           c.customer_name,
           c.email,
           c.phone,
           c.age,
           c.gender,
           c.city,
           c.state,
           clv.total_spent,
           clv.total_orders,
           clv.avg_order_value,
           clv.annual_clv,
           rfm.customer_segment,
           hvc.customer_tier,
           cr.churn_risk_level,
           pfa.purchase_frequency_segment
    FROM customers_enriched c
    LEFT JOIN customer_lifetime_value clv ON c.customer_id = clv.customer_id
    LEFT JOIN customer_rfm_analysis rfm ON c.customer_id = rfm.customer_id
    LEFT JOIN high_value_customers hvc ON c.customer_id = hvc.customer_id
    LEFT JOIN customer_churn_risk cr ON c.customer_id = cr.customer_id
    LEFT JOIN purchase_frequency_analysis pfa ON c.customer_id = pfa.customer_id
""")

# Report 2: Sales Performance Analytics
sales_performance_analytics_df = spark.sql("""
    SELECT gp.state,
           gp.city,
           gp.total_customers,
           gp.total_orders,
           gp.total_revenue,
           gp.avg_order_value,
           gp.revenue_per_customer,
           cpm.total_products,
           cpm.total_quantity_sold,
           spp.season,
           spp.total_revenue AS seasonal_revenue
    FROM geographic_performance gp
    JOIN category_performance_metrics cpm ON 1=1  -- Cross join for aggregated metrics
    JOIN seasonal_purchase_patterns spp ON 1=1
    WHERE spp.order_year = YEAR(CURRENT_DATE)
    LIMIT 100
""")

# Report 3: Product Intelligence Report
product_intelligence_report_df = spark.sql("""
    SELECT p.category,
           p.product_name,
           p.price,
           cpm.total_quantity_sold,
           cpm.total_revenue,
           pa.product_b AS frequently_bought_with,
           pa.affinity_percentage,
           RANK() OVER (PARTITION BY p.category ORDER BY cpm.total_revenue DESC) as category_rank
    FROM products_enriched p
    JOIN category_performance_metrics cpm ON p.category = cpm.category
    LEFT JOIN product_affinity_matrix pa ON p.product_name = pa.product_a
    WHERE cpm.total_revenue > 0
    ORDER BY cpm.total_revenue DESC
""")

# Report 4: Customer Retention Analysis
customer_retention_analysis_df = spark.sql("""
    SELECT cr.churn_risk_level,
           COUNT(DISTINCT cr.customer_id) AS customer_count,
           ROUND(AVG(cr.days_since_last_order), 2) AS avg_days_since_last_order,
           ROUND(SUM(clv.total_spent), 2) AS total_revenue_at_risk,
           ROUND(AVG(clv.total_spent), 2) AS avg_clv,
           ROUND(COUNT(DISTINCT cr.customer_id) * 100.0 / total_customers.count, 2) AS percentage_of_customers
    FROM customer_churn_risk cr
    JOIN customer_lifetime_value clv ON cr.customer_id = clv.customer_id
    CROSS JOIN (SELECT COUNT(DISTINCT customer_id) as count FROM customers_enriched) total_customers
    GROUP BY cr.churn_risk_level, total_customers.count
    ORDER BY 
        CASE cr.churn_risk_level
            WHEN 'High Risk' THEN 1
            WHEN 'Medium Risk' THEN 2
            WHEN 'Low Risk' THEN 3
            ELSE 4
        END
""")

# Report 5: Marketing Segmentation Report
marketing_segmentation_report_df = spark.sql("""
    SELECT rfm.customer_segment,
           ac.age_group,
           COUNT(DISTINCT rfm.customer_id) AS customer_count,
           ROUND(AVG(rfm.monetary), 2) AS avg_customer_value,
           ROUND(AVG(rfm.frequency), 2) AS avg_order_frequency,
           ROUND(AVG(rfm.recency_days), 2) AS avg_recency_days,
           ROUND(SUM(rfm.monetary), 2) AS total_segment_value
    FROM customer_rfm_analysis rfm
    JOIN customer_age_cohorts ac ON 1=1  -- Simplified join for demo
    GROUP BY rfm.customer_segment, ac.age_group
    ORDER BY total_segment_value DESC
""")

# Report 6: Revenue Trend Analysis
revenue_trend_analysis_df = spark.sql("""
    SELECT spp.order_year,
           spp.order_quarter,
           spp.season,
           spp.total_orders,
           spp.total_revenue,
           spp.unique_customers,
           spp.avg_order_value,
           LAG(spp.total_revenue) OVER (ORDER BY spp.order_year, spp.order_quarter) AS prev_quarter_revenue,
           ROUND(((spp.total_revenue - LAG(spp.total_revenue) OVER (ORDER BY spp.order_year, spp.order_quarter)) / 
                  LAG(spp.total_revenue) OVER (ORDER BY spp.order_year, spp.order_quarter)) * 100, 2) AS revenue_growth_percent
    FROM seasonal_purchase_patterns spp
    ORDER BY spp.order_year DESC, spp.order_quarter DESC
""")

# Report 7: Cross-Sell Opportunities
cross_sell_opportunities_df = spark.sql("""
    SELECT c.customer_id,
           c.customer_name,
           c.email,
           hvc.customer_tier,
           STRING_AGG(DISTINCT p.category, ', ') AS purchased_categories,
           pa.product_a AS recommended_product,
           pa.product_b AS complementary_product,
           pa.affinity_percentage,
           clv.total_spent,
           cr.churn_risk_level
    FROM customers_enriched c
    JOIN high_value_customers hvc ON c.customer_id = hvc.customer_id
    JOIN customer_lifetime_value clv ON c.customer_id = clv.customer_id
    JOIN customer_churn_risk cr ON c.customer_id = cr.customer_id
    JOIN orders_with_details o ON c.customer_id = o.customer_id
    JOIN order_items oi ON o.order_id = oi.order_id
    JOIN products_enriched p ON oi.product_id = p.product_id
    LEFT JOIN product_affinity_matrix pa ON p.product_name = pa.product_a
    WHERE hvc.customer_tier IN ('VIP', 'Premium') AND cr.churn_risk_level != 'High Risk'
    GROUP BY c.customer_id, c.customer_name, c.email, hvc.customer_tier, 
             pa.product_a, pa.product_b, pa.affinity_percentage, clv.total_spent, cr.churn_risk_level
    ORDER BY clv.total_spent DESC, pa.affinity_percentage DESC
""")

# Report 8: Geographic Expansion Insights
geographic_expansion_insights_df = spark.sql("""
    SELECT gp.state,
           COUNT(DISTINCT gp.city) AS cities_count,
           gp.total_customers,
           gp.total_revenue,
           gp.revenue_per_customer,
           ROUND(gp.total_revenue / COUNT(DISTINCT gp.city), 2) AS revenue_per_city,
           CASE 
               WHEN gp.revenue_per_customer >= 1000 AND COUNT(DISTINCT gp.city) <= 5 THEN 'High Potential'
               WHEN gp.revenue_per_customer >= 500 THEN 'Medium Potential'
               ELSE 'Low Potential'
           END AS expansion_potential
    FROM geographic_performance gp
    GROUP BY gp.state, gp.total_customers, gp.total_revenue, gp.revenue_per_customer
    ORDER BY gp.total_revenue DESC
""")

# Report 9: Customer Acquisition Cost Analysis
customer_acquisition_analysis_df = spark.sql("""
    SELECT DATE_FORMAT(o.order_date, 'yyyy-MM') AS acquisition_month,
           COUNT(DISTINCT first_orders.customer_id) AS new_customers,
           ROUND(SUM(first_orders.total_amount), 2) AS first_purchase_revenue,
           ROUND(AVG(first_orders.total_amount), 2) AS avg_first_purchase,
           ROUND(SUM(clv.total_spent), 2) AS total_ltv,
           ROUND(SUM(clv.total_spent) / COUNT(DISTINCT first_orders.customer_id), 2) AS avg_ltv_per_customer
    FROM (
        SELECT customer_id, MIN(order_date) AS first_order_date, 
               FIRST_VALUE(total_amount) OVER (PARTITION BY customer_id ORDER BY order_date) AS total_amount
        FROM orders_with_details
    ) first_orders
    JOIN orders_with_details o ON first_orders.customer_id = o.customer_id AND first_orders.first_order_date = o.order_date
    JOIN customer_lifetime_value clv ON first_orders.customer_id = clv.customer_id
    GROUP BY DATE_FORMAT(o.order_date, 'yyyy-MM')
    ORDER BY acquisition_month DESC
""")

# Report 10: Product Category Cross-Sell Matrix
category_cross_sell_matrix_df = spark.sql("""
    SELECT c1.category AS primary_category,
           c2.category AS cross_sell_category,
           COUNT(DISTINCT basket.order_id) AS co_occurrence_orders,
           ROUND(COUNT(DISTINCT basket.order_id) * 100.0 / total_orders.count, 2) AS cross_sell_rate,
           ROUND(AVG(basket.order_total), 2) AS avg_basket_size
    FROM (
        SELECT oi1.order_id, 
               p1.category AS cat1, 
               p2.category AS cat2,
               SUM(oi1.price * oi1.quantity + oi2.price * oi2.quantity) AS order_total
        FROM order_items oi1
        JOIN order_items oi2 ON oi1.order_id = oi2.order_id AND oi1.product_id != oi2.product_id
        JOIN products_enriched p1 ON oi1.product_id = p1.product_id
        JOIN products_enriched p2 ON oi2.product_id = p2.product_id
        WHERE p1.category != p2.category
        GROUP BY oi1.order_id, p1.category, p2.category
    ) basket
    JOIN category_performance_metrics c1 ON basket.cat1 = c1.category
    JOIN category_performance_metrics c2 ON basket.cat2 = c2.category
    CROSS JOIN (SELECT COUNT(DISTINCT order_id) as count FROM orders_with_details) total_orders
    GROUP BY c1.category, c2.category, total_orders.count
    HAVING COUNT(DISTINCT basket.order_id) >= 10
    ORDER BY cross_sell_rate DESC
""")

# Function to write DataFrame to S3 in CSV format with comprehensive error handling
def write_df_to_s3_csv(df, path, report_name):
    try:
        if df.count() > 0:
            df.coalesce(1).write.mode("overwrite").option("header", "true").csv(path)
            print(f"✅ {report_name} written to {path} in CSV format. Row count: {df.count()}")
        else:
            print(f"⚠️ {report_name} DataFrame is empty. Not writing to {path}")
    except Exception as e:
        print(f"❌ Error writing {report_name} to {path}: {str(e)}")

# Write all comprehensive reports to S3
print("🚀 Starting Customer 360 Comprehensive Analytics Export...")

write_df_to_s3_csv(customer_360_dashboard_df, f"s3a://{s3_bucket}/customer360_reports/customer_360_dashboard", "Customer 360 Dashboard")
write_df_to_s3_csv(sales_performance_analytics_df, f"s3a://{s3_bucket}/customer360_reports/sales_performance_analytics", "Sales Performance Analytics")
write_df_to_s3_csv(product_intelligence_report_df, f"s3a://{s3_bucket}/customer360_reports/product_intelligence_report", "Product Intelligence Report")
write_df_to_s3_csv(customer_retention_analysis_df, f"s3a://{s3_bucket}/customer360_reports/customer_retention_analysis", "Customer Retention Analysis")
write_df_to_s3_csv(marketing_segmentation_report_df, f"s3a://{s3_bucket}/customer360_reports/marketing_segmentation_report", "Marketing Segmentation Report")
write_df_to_s3_csv(revenue_trend_analysis_df, f"s3a://{s3_bucket}/customer360_reports/revenue_trend_analysis", "Revenue Trend Analysis")
write_df_to_s3_csv(cross_sell_opportunities_df, f"s3a://{s3_bucket}/customer360_reports/cross_sell_opportunities", "Cross-Sell Opportunities")
write_df_to_s3_csv(geographic_expansion_insights_df, f"s3a://{s3_bucket}/customer360_reports/geographic_expansion_insights", "Geographic Expansion Insights")
write_df_to_s3_csv(customer_acquisition_analysis_df, f"s3a://{s3_bucket}/customer360_reports/customer_acquisition_analysis", "Customer Acquisition Analysis")
write_df_to_s3_csv(category_cross_sell_matrix_df, f"s3a://{s3_bucket}/customer360_reports/category_cross_sell_matrix", "Category Cross-Sell Matrix")

print("✨ Customer 360 Comprehensive Analytics Export Complete!")
spark.stop()