from pyspark.sql import SparkSession 
from pyspark.sql.functions import col, lit, concat, date_format, when, sum, count, avg, max, min, round, datediff, current_date, year, month, dayofweek, regexp_replace, upper, lower, split, size, coalesce

# Create a SparkSession
spark = SparkSession.builder \
    .appName("Customer360TransformAndWriteToHive") \
    .enableHiveSupport() \
    .getOrCreate()

# Create Hive database if it doesn't exist
spark.sql("CREATE DATABASE IF NOT EXISTS customer360")

# Load data from Hive
spark.sql("USE customer360")

# Function to check if DataFrame is not empty
def check_df_not_empty(df, table_name):
    if df.count() > 0:
        print(f"Data found in {table_name} table.")
        return True
    else:
        print(f"No data found in {table_name} table.")
        return False

# Function to write DataFrame to Hive
def write_df_to_hive(df, table_name):
    try:
        df.write.mode("overwrite").saveAsTable(table_name)
        print(f"Data successfully written to {table_name} in Hive.")
    except Exception as e:
        print(f"Error writing data to {table_name} in Hive: {e}")

# Read data from S3 - s3a://datawarehouse360/customer360/
customers_df = spark.read.parquet("s3a://datawarehouse360/customer360/customers/")
accounts_df = spark.read.parquet("s3a://datawarehouse360/customer360/accounts/")
transactions_df = spark.read.parquet("s3a://datawarehouse360/customer360/transactions/")
products_df = spark.read.parquet("s3a://datawarehouse360/customer360/products/")
orders_df = spark.read.parquet("s3a://datawarehouse360/customer360/orders/")
order_items_df = spark.read.parquet("s3a://datawarehouse360/customer360/order_items/")
customer_interactions_df = spark.read.parquet("s3a://datawarehouse360/customer360/customer_interactions/")
payments_df = spark.read.parquet("s3a://datawarehouse360/customer360/payments/")
customer_segments_df = spark.read.parquet("s3a://datawarehouse360/customer360/customer_segments/")
support_tickets_df = spark.read.parquet("s3a://datawarehouse360/customer360/support_tickets/")
customer_preferences_df = spark.read.parquet("s3a://datawarehouse360/customer360/customer_preferences/")
loyalty_program_df = spark.read.parquet("s3a://datawarehouse360/customer360/loyalty_program/")

if check_df_not_empty(customers_df, "Customers"):
    # Add FullName and Age columns to Customers
    customers_df = customers_df.withColumn("FullName", concat(col("FirstName"), lit(" "), col("LastName"))) \
        .withColumn("Age", round(datediff(current_date(), col("DateOfBirth")) / 365.25, 0)) \
        .withColumn("EmailDomain", split(col("Email"), "@").getItem(1)) \
        .withColumn("CustomerTenure", datediff(current_date(), col("RegistrationDate")))

if check_df_not_empty(customers_df, "Customers"):
    # Format DateOfBirth and RegistrationDate
    customers_df = customers_df.withColumn("DateOfBirthFormatted", date_format(col("DateOfBirth"), "dd-MM-yyyy")) \
        .withColumn("RegistrationDateFormatted", date_format(col("RegistrationDate"), "dd-MM-yyyy"))

if check_df_not_empty(transactions_df, "Transactions"):
    # Format TransactionDate and add transaction categorization
    transactions_df = transactions_df.withColumn("TransactionDateFormatted", date_format(col("TransactionDate"), "dd-MM-yyyy HH:mm")) \
        .withColumn("TransactionType", when(col("Amount") > 0, "Credit").otherwise("Debit")) \
        .withColumn("TransactionMonth", month(col("TransactionDate"))) \
        .withColumn("TransactionYear", year(col("TransactionDate"))) \
        .withColumn("TransactionDayOfWeek", dayofweek(col("TransactionDate")))

if check_df_not_empty(orders_df, "Orders"):
    # Format OrderDate and add order categorization
    orders_df = orders_df.withColumn("OrderDateFormatted", date_format(col("OrderDate"), "dd-MM-yyyy")) \
        .withColumn("OrderProcessingDays", datediff(col("ShippedDate"), col("OrderDate"))) \
        .withColumn("OrderSeason", when(month(col("OrderDate")).isin([12, 1, 2]), "Winter")
                                 .when(month(col("OrderDate")).isin([3, 4, 5]), "Spring")
                                 .when(month(col("OrderDate")).isin([6, 7, 8]), "Summer")
                                 .otherwise("Fall"))

if check_df_not_empty(customers_df, "Customers") and check_df_not_empty(orders_df, "Orders"):
    # Join Customers and Orders to create comprehensive customer order view
    customer_orders_df = orders_df \
        .join(customers_df.select("CustomerID", col("FullName").alias("CustomerName"), "Email", "City", "State"), "CustomerID") \
        .select("OrderID", "CustomerName", "Email", "City", "State", "OrderDateFormatted", "TotalAmount", "OrderStatus", "OrderSeason")
    write_df_to_hive(customer_orders_df, "customer360.customer_orders")

if check_df_not_empty(transactions_df, "Transactions"):
    # Calculate total transaction amount per customer
    customer_transaction_summary_df = transactions_df.groupBy("CustomerID") \
        .agg(sum("Amount").alias("TotalTransactionAmount"),
             count("TransactionID").alias("TransactionCount"),
             avg("Amount").alias("AverageTransactionAmount"),
             max("Amount").alias("MaxTransactionAmount"),
             min("Amount").alias("MinTransactionAmount")) \
        .withColumn("AverageTransactionAmount", round(col("AverageTransactionAmount"), 2))
    write_df_to_hive(customer_transaction_summary_df, "customer360.customer_transaction_summary")

if check_df_not_empty(orders_df, "Orders"):
    # Count the number of orders per customer
    customer_order_count_df = orders_df.groupBy("CustomerID") \
        .agg(count("OrderID").alias("OrderCount"),
             sum("TotalAmount").alias("TotalOrderValue"),
             avg("TotalAmount").alias("AverageOrderValue"),
             max("OrderDate").alias("LastOrderDate")) \
        .withColumn("AverageOrderValue", round(col("AverageOrderValue"), 2))
    write_df_to_hive(customer_order_count_df, "customer360.customer_order_summary")

if check_df_not_empty(customer_segments_df, "CustomerSegments"):
    # Filter high-value customers
    high_value_customers_df = customer_segments_df.filter(col("SegmentName") == "Premium")
    write_df_to_hive(high_value_customers_df, "customer360.high_value_customers")

if check_df_not_empty(support_tickets_df, "SupportTickets"):
    # Calculate average resolution time per customer
    support_summary_df = support_tickets_df \
        .withColumn("ResolutionDays", datediff(col("ResolvedDate"), col("CreatedDate"))) \
        .groupBy("CustomerID") \
        .agg(count("TicketID").alias("TotalTickets"),
             avg("ResolutionDays").alias("AverageResolutionDays"),
             max("CreatedDate").alias("LastTicketDate")) \
        .withColumn("AverageResolutionDays", round(col("AverageResolutionDays"), 1))
    write_df_to_hive(support_summary_df, "customer360.customer_support_summary")

if check_df_not_empty(transactions_df, "Transactions"):
    # Find monthly transaction patterns
    monthly_transaction_trends_df = transactions_df \
        .groupBy("TransactionYear", "TransactionMonth") \
        .agg(sum("Amount").alias("MonthlyTransactionAmount"),
             count("TransactionID").alias("MonthlyTransactionCount"),
             avg("Amount").alias("AverageMonthlyTransaction")) \
        .orderBy("TransactionYear", "TransactionMonth")
    write_df_to_hive(monthly_transaction_trends_df, "customer360.monthly_transaction_trends")

if check_df_not_empty(orders_df, "Orders"):
    # Create order status analysis
    order_status_analysis_df = orders_df \
        .groupBy("OrderStatus", "OrderSeason") \
        .agg(count("OrderID").alias("OrderCount"),
             sum("TotalAmount").alias("TotalRevenue"),
             avg("OrderProcessingDays").alias("AverageProcessingDays")) \
        .withColumn("AverageProcessingDays", round(col("AverageProcessingDays"), 1)) \
        .orderBy(col("TotalRevenue").desc())
    write_df_to_hive(order_status_analysis_df, "customer360.order_status_analysis")

if check_df_not_empty(order_items_df, "OrderItems") and check_df_not_empty(products_df, "Products"):
    # Join OrderItems with Products to get product insights
    product_sales_df = order_items_df.join(products_df, "ProductID") \
        .select("OrderItemID", "OrderID", "ProductName", "Category", "Quantity", "UnitPrice", "TotalPrice")
    write_df_to_hive(product_sales_df, "customer360.product_sales")

if check_df_not_empty(customer_interactions_df, "CustomerInteractions"):
    # Aggregate customer interactions by type and channel
    interaction_summary_df = customer_interactions_df \
        .groupBy("InteractionType", "Channel") \
        .agg(count("InteractionID").alias("InteractionCount"),
             avg(datediff(current_date(), col("InteractionDate"))).alias("DaysSinceLastInteraction")) \
        .withColumn("DaysSinceLastInteraction", round(col("DaysSinceLastInteraction"), 0)) \
        .orderBy(col("InteractionCount").desc())
    write_df_to_hive(interaction_summary_df, "customer360.interaction_summary")

if check_df_not_empty(payments_df, "Payments") and check_df_not_empty(orders_df, "Orders"):
    # Join payment data with orders for payment analysis
    payment_analysis_df = payments_df.alias("p") \
        .join(orders_df.alias("o"), "OrderID") \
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
    write_df_to_hive(payment_analysis_df, "customer360.payment_analysis")

if check_df_not_empty(loyalty_program_df, "LoyaltyProgram") and check_df_not_empty(customers_df, "Customers"):
    # Calculate loyalty program effectiveness
    loyalty_effectiveness_df = loyalty_program_df.join(customers_df, "CustomerID") \
        .groupBy("LoyaltyTier") \
        .agg(count("CustomerID").alias("CustomerCount"),
             avg("PointsEarned").alias("AveragePointsEarned"),
             avg("PointsRedeemed").alias("AveragePointsRedeemed"),
             sum("PointsEarned").alias("TotalPointsEarned")) \
        .withColumn("RedemptionRate", round((col("AveragePointsRedeemed") / col("AveragePointsEarned")) * 100, 2))
    write_df_to_hive(loyalty_effectiveness_df, "customer360.loyalty_effectiveness")

if check_df_not_empty(customers_df, "Customers") and check_df_not_empty(customer_transaction_summary_df, "CustomerTransactionSummary"):
    # Create comprehensive customer 360 view
    customer_360_view_df = customers_df \
        .join(customer_transaction_summary_df, "CustomerID", "left") \
        .join(customer_order_count_df, "CustomerID", "left") \
        .join(support_summary_df, "CustomerID", "left") \
        .select("CustomerID", "FullName", "Email", "City", "State", "Age", "CustomerTenure", "EmailDomain",
                coalesce(col("TotalTransactionAmount"), lit(0)).alias("TotalTransactionAmount"),
                coalesce(col("TransactionCount"), lit(0)).alias("TransactionCount"),
                coalesce(col("OrderCount"), lit(0)).alias("OrderCount"),
                coalesce(col("TotalOrderValue"), lit(0)).alias("TotalOrderValue"),
                coalesce(col("TotalTickets"), lit(0)).alias("SupportTickets"))
    write_df_to_hive(customer_360_view_df, "customer360.customer_360_view")

print("Customer-360 data successfully transformed and written to Hive.")