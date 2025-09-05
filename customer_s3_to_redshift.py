from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, concat, date_format, when, sum, count, avg, max, min, round, datediff, current_date, year, month, dayofweek, split, coalesce

# Create a SparkSession
spark = SparkSession.builder \
    .appName("Customer360TransformAndWriteToRedshift") \
    .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.2.0,com.amazonaws:aws-java-sdk-bundle:1.11.271") \
    .getOrCreate()

# Define S3 and Redshift connection parameters
s3_bucket = "datawarehouse360"
redshift_url = "jdbc:redshift://customer360-redshift-cluster.c9xkjzxvw2kj.us-east-1.redshift.amazonaws.com:5439/customer360_dw"
redshift_properties = {
    "user": "customer_admin",
    "password": "Customer360@2024",
    "driver": "com.amazon.redshift.jdbc42.Driver"
}

# Function to write DataFrame to Redshift
def write_to_redshift(df, table_name, mode="overwrite"):
    try:
        df.write \
            .format("jdbc") \
            .option("url", redshift_url) \
            .option("dbtable", table_name) \
            .option("user", redshift_properties["user"]) \
            .option("password", redshift_properties["password"]) \
            .option("driver", redshift_properties["driver"]) \
            .mode(mode) \
            .save()
        print(f"Data successfully written to {table_name} in Redshift.")
    except Exception as e:
        print(f"Error writing data to {table_name} in Redshift: {e}")

# Read data from S3
customers_df = spark.read.parquet(f"s3a://{s3_bucket}/customer360/customers")
accounts_df = spark.read.parquet(f"s3a://{s3_bucket}/customer360/accounts")
transactions_df = spark.read.parquet(f"s3a://{s3_bucket}/customer360/transactions")
products_df = spark.read.parquet(f"s3a://{s3_bucket}/customer360/products")
orders_df = spark.read.parquet(f"s3a://{s3_bucket}/customer360/orders")
order_items_df = spark.read.parquet(f"s3a://{s3_bucket}/customer360/order_items")
customer_interactions_df = spark.read.parquet(f"s3a://{s3_bucket}/customer360/customer_interactions")
payments_df = spark.read.parquet(f"s3a://{s3_bucket}/customer360/payments")
customer_segments_df = spark.read.parquet(f"s3a://{s3_bucket}/customer360/customer_segments")
support_tickets_df = spark.read.parquet(f"s3a://{s3_bucket}/customer360/support_tickets")
customer_preferences_df = spark.read.parquet(f"s3a://{s3_bucket}/customer360/customer_preferences")
loyalty_program_df = spark.read.parquet(f"s3a://{s3_bucket}/customer360/loyalty_program")

# Transform Customers data
customers_transformed_df = customers_df.withColumn("FullName", concat(col("FirstName"), lit(" "), col("LastName"))) \
    .withColumn("Age", round(datediff(current_date(), col("DateOfBirth")) / 365.25, 0)) \
    .withColumn("EmailDomain", split(col("Email"), "@").getItem(1)) \
    .withColumn("CustomerTenure", datediff(current_date(), col("RegistrationDate"))) \
    .withColumn("DateOfBirthFormatted", date_format(col("DateOfBirth"), "dd-MM-yyyy")) \
    .withColumn("RegistrationDateFormatted", date_format(col("RegistrationDate"), "dd-MM-yyyy"))

# Transform Transactions data
transactions_transformed_df = transactions_df.withColumn("TransactionDateFormatted", date_format(col("TransactionDate"), "dd-MM-yyyy HH:mm")) \
    .withColumn("TransactionType", when(col("Amount") > 0, "Credit").otherwise("Debit")) \
    .withColumn("TransactionMonth", month(col("TransactionDate"))) \
    .withColumn("TransactionYear", year(col("TransactionDate"))) \
    .withColumn("TransactionDayOfWeek", dayofweek(col("TransactionDate")))

# Transform Orders data
orders_transformed_df = orders_df.withColumn("OrderDateFormatted", date_format(col("OrderDate"), "dd-MM-yyyy")) \
    .withColumn("OrderProcessingDays", datediff(col("ShippedDate"), col("OrderDate"))) \
    .withColumn("OrderSeason", when(month(col("OrderDate")).isin([12, 1, 2]), "Winter")
                               .when(month(col("OrderDate")).isin([3, 4, 5]), "Spring")
                               .when(month(col("OrderDate")).isin([6, 7, 8]), "Summer")
                               .otherwise("Fall"))

# Create comprehensive customer orders view
customer_orders_df = orders_transformed_df \
    .join(customers_transformed_df.select("CustomerID", col("FullName").alias("CustomerName"), "Email", "City", "State"), "CustomerID") \
    .select("OrderID", "CustomerName", "Email", "City", "State", "OrderDateFormatted", "TotalAmount", "OrderStatus", "OrderSeason")

# Calculate customer transaction summary
customer_transaction_summary_df = transactions_transformed_df.groupBy("CustomerID") \
    .agg(sum("Amount").alias("TotalTransactionAmount"),
         count("TransactionID").alias("TransactionCount"),
         round(avg("Amount"), 2).alias("AverageTransactionAmount"),
         max("Amount").alias("MaxTransactionAmount"),
         min("Amount").alias("MinTransactionAmount"))

# Calculate customer order summary
customer_order_summary_df = orders_transformed_df.groupBy("CustomerID") \
    .agg(count("OrderID").alias("OrderCount"),
         sum("TotalAmount").alias("TotalOrderValue"),
         round(avg("TotalAmount"), 2).alias("AverageOrderValue"),
         max("OrderDate").alias("LastOrderDate"))

# Filter high-value customers
high_value_customers_df = customer_segments_df.filter(col("SegmentName") == "Premium")

# Calculate support summary with resolution time
support_summary_df = support_tickets_df \
    .withColumn("ResolutionDays", datediff(col("ResolvedDate"), col("CreatedDate"))) \
    .groupBy("CustomerID") \
    .agg(count("TicketID").alias("TotalTickets"),
         round(avg("ResolutionDays"), 1).alias("AverageResolutionDays"),
         max("CreatedDate").alias("LastTicketDate"))

# Monthly transaction trends analysis
monthly_transaction_trends_df = transactions_transformed_df \
    .groupBy("TransactionYear", "TransactionMonth") \
    .agg(sum("Amount").alias("MonthlyTransactionAmount"),
         count("TransactionID").alias("MonthlyTransactionCount"),
         round(avg("Amount"), 2).alias("AverageMonthlyTransaction")) \
    .orderBy("TransactionYear", "TransactionMonth")

# Order status analysis by season
order_status_analysis_df = orders_transformed_df \
    .groupBy("OrderStatus", "OrderSeason") \
    .agg(count("OrderID").alias("OrderCount"),
         sum("TotalAmount").alias("TotalRevenue"),
         round(avg("OrderProcessingDays"), 1).alias("AverageProcessingDays")) \
    .orderBy(col("TotalRevenue").desc())

# Product sales analysis
product_sales_df = order_items_df.join(products_df, "ProductID") \
    .select("OrderItemID", "OrderID", "ProductName", "Category", "Quantity", "UnitPrice", "TotalPrice")

# Customer interaction summary by type and channel
interaction_summary_df = customer_interactions_df \
    .groupBy("InteractionType", "Channel") \
    .agg(count("InteractionID").alias("InteractionCount"),
         round(avg(datediff(current_date(), col("InteractionDate"))), 0).alias("DaysSinceLastInteraction")) \
    .orderBy(col("InteractionCount").desc())

# Payment analysis with order correlation
payment_analysis_df = payments_df.alias("p") \
    .join(orders_transformed_df.alias("o"), "OrderID") \
    .select(
        col("p.PaymentID"),
        col("p.CustomerID").alias("PaymentCustomerID"),
        col("o.CustomerID").alias("OrderCustomerID"),
        col("p.PaymentMethod"),
        col("p.PaymentAmount"),
        col("p.PaymentDate"),
        col("p.PaymentStatus"),
        col("o.TotalAmount").alias("OrderAmount")
    )

# Loyalty program effectiveness analysis
loyalty_effectiveness_df = loyalty_program_df.join(customers_transformed_df, "CustomerID") \
    .groupBy("LoyaltyTier") \
    .agg(count("CustomerID").alias("CustomerCount"),
         round(avg("PointsEarned"), 0).alias("AveragePointsEarned"),
         round(avg("PointsRedeemed"), 0).alias("AveragePointsRedeemed"),
         sum("PointsEarned").alias("TotalPointsEarned")) \
    .withColumn("RedemptionRate", round((col("AveragePointsRedeemed") / col("AveragePointsEarned")) * 100, 2))

# Customer 360 comprehensive view
customer_360_view_df = customers_transformed_df \
    .join(customer_transaction_summary_df, "CustomerID", "left") \
    .join(customer_order_summary_df, "CustomerID", "left") \
    .join(support_summary_df, "CustomerID", "left") \
    .select("CustomerID", "FullName", "Email", "City", "State", "Age", "CustomerTenure", "EmailDomain",
            coalesce(col("TotalTransactionAmount"), lit(0)).alias("TotalTransactionAmount"),
            coalesce(col("TransactionCount"), lit(0)).alias("TransactionCount"),
            coalesce(col("OrderCount"), lit(0)).alias("OrderCount"),
            coalesce(col("TotalOrderValue"), lit(0)).alias("TotalOrderValue"),
            coalesce(col("TotalTickets"), lit(0)).alias("SupportTickets"))

# Customer segmentation based on transaction behavior
customer_behavioral_segments_df = customer_360_view_df \
    .withColumn("CustomerSegment", 
        when((col("TotalOrderValue") > 5000) & (col("OrderCount") > 10), "High Value Frequent")
        .when((col("TotalOrderValue") > 5000) & (col("OrderCount") <= 10), "High Value Occasional")
        .when((col("TotalOrderValue") <= 5000) & (col("OrderCount") > 10), "Low Value Frequent")
        .otherwise("Low Value Occasional"))

# Customer lifetime value calculation
customer_ltv_df = customer_360_view_df \
    .withColumn("CustomerLTV", 
        round((col("TotalOrderValue") / col("CustomerTenure")) * 365 * 3, 2)) \
    .withColumn("CLVCategory", 
        when(col("CustomerLTV") > 10000, "High LTV")
        .when(col("CustomerLTV").between(5000, 10000), "Medium LTV")
        .otherwise("Low LTV"))

# Product category performance analysis
product_category_performance_df = product_sales_df \
    .groupBy("Category") \
    .agg(sum("TotalPrice").alias("CategoryRevenue"),
         sum("Quantity").alias("TotalQuantitySold"),
         count("OrderItemID").alias("TotalOrders"),
         round(avg("UnitPrice"), 2).alias("AverageUnitPrice")) \
    .orderBy(col("CategoryRevenue").desc())

# Customer churn prediction indicators
customer_churn_indicators_df = customer_360_view_df \
    .withColumn("DaysSinceLastOrder", datediff(current_date(), col("LastOrderDate"))) \
    .withColumn("ChurnRisk", 
        when(col("DaysSinceLastOrder") > 180, "High Risk")
        .when(col("DaysSinceLastOrder").between(90, 180), "Medium Risk")
        .when(col("DaysSinceLastOrder").between(30, 90), "Low Risk")
        .otherwise("Active"))

# Write all transformed data to Redshift
write_to_redshift(customers_transformed_df, "customer360.customers_transformed")
write_to_redshift(transactions_transformed_df, "customer360.transactions_transformed")
write_to_redshift(orders_transformed_df, "customer360.orders_transformed")
write_to_redshift(customer_orders_df, "customer360.customer_orders")
write_to_redshift(customer_transaction_summary_df, "customer360.customer_transaction_summary")
write_to_redshift(customer_order_summary_df, "customer360.customer_order_summary")
write_to_redshift(high_value_customers_df, "customer360.high_value_customers")
write_to_redshift(support_summary_df, "customer360.customer_support_summary")
write_to_redshift(monthly_transaction_trends_df, "customer360.monthly_transaction_trends")
write_to_redshift(order_status_analysis_df, "customer360.order_status_analysis")
write_to_redshift(product_sales_df, "customer360.product_sales")
write_to_redshift(interaction_summary_df, "customer360.interaction_summary")
write_to_redshift(payment_analysis_df, "customer360.payment_analysis")
write_to_redshift(loyalty_effectiveness_df, "customer360.loyalty_effectiveness")
write_to_redshift(customer_360_view_df, "customer360.customer_360_view")
write_to_redshift(customer_behavioral_segments_df, "customer360.customer_behavioral_segments")
write_to_redshift(customer_ltv_df, "customer360.customer_lifetime_value")
write_to_redshift(product_category_performance_df, "customer360.product_category_performance")
write_to_redshift(customer_churn_indicators_df, "customer360.customer_churn_indicators")

print("Customer-360 data successfully transformed and written to Redshift.")

# Stop Spark session
spark.stop()