from pyspark.sql import SparkSession

# Create a SparkSession
spark = SparkSession.builder.\
appName("Customer360ReadAndWriteToS3")\
.master("yarn")\
.enableHiveSupport()\
.getOrCreate()

# Database connection parameters for Customer-360 system
db_url = "jdbc:postgresql://customer-db-cluster.cniiuy20s4z2.ap-south-1.rds.amazonaws.com:5432/customer360_db"
db_properties = {
    "user": "customer_admin",
    "password": "customer123",
    "driver": "org.postgresql.Driver"
}

# Function to write DataFrame to S3
def write_df_to_s3(df, path, format):
    try:
        if df.count() > 0:
            df.write.mode("overwrite").format(format).save(path)
            print(f"Data successfully written to {path} in {format} format.")
        else:
            print(f"No data found in DataFrame for {path}.")
    except Exception as e:
        print(f"Error writing data to {path} in {format} format: {e}")

# Function to check if DataFrame is not empty
def check_df_not_empty(df, table_name):
    if df.count() > 0:
        print(f"Data found in {table_name} table.")
        return True
    else:
        print(f"No data found in {table_name} table.")
        return False

try:
    # Read data from Customers table
    customers_df = spark.read.jdbc(url=db_url, table="Customers", properties=db_properties)
    if check_df_not_empty(customers_df, "Customers"):
        write_df_to_s3(customers_df, f"s3a://datawarehouse360/customer360/customers", "parquet")
    
    # Read data from Accounts table
    accounts_df = spark.read.jdbc(url=db_url, table="Accounts", properties=db_properties)
    if check_df_not_empty(accounts_df, "Accounts"):
        write_df_to_s3(accounts_df, f"s3a://datawarehouse360/customer360/accounts", "parquet")

    # Read data from Transactions table
    transactions_df = spark.read.jdbc(url=db_url, table="Transactions", properties=db_properties)
    if check_df_not_empty(transactions_df, "Transactions"):
        write_df_to_s3(transactions_df, f"s3a://datawarehouse360/customer360/transactions", "parquet")

    # Read data from Products table
    products_df = spark.read.jdbc(url=db_url, table="Products", properties=db_properties)
    if check_df_not_empty(products_df, "Products"):
        write_df_to_s3(products_df, f"s3a://datawarehouse360/customer360/products", "parquet")

    # Read data from Orders table
    orders_df = spark.read.jdbc(url=db_url, table="Orders", properties=db_properties)
    if check_df_not_empty(orders_df, "Orders"):
        write_df_to_s3(orders_df, f"s3a://datawarehouse360/customer360/orders", "parquet")

    # Read data from OrderItems table
    order_items_df = spark.read.jdbc(url=db_url, table="OrderItems", properties=db_properties)
    if check_df_not_empty(order_items_df, "OrderItems"):
        write_df_to_s3(order_items_df, f"s3a://datawarehouse360/customer360/order_items", "parquet")

    # Read data from CustomerInteractions table
    customer_interactions_df = spark.read.jdbc(url=db_url, table="CustomerInteractions", properties=db_properties)
    if check_df_not_empty(customer_interactions_df, "CustomerInteractions"):
        write_df_to_s3(customer_interactions_df, f"s3a://datawarehouse360/customer360/customer_interactions", "parquet")

    # Read data from Payments table
    payments_df = spark.read.jdbc(url=db_url, table="Payments", properties=db_properties)
    if check_df_not_empty(payments_df, "Payments"):
        write_df_to_s3(payments_df, f"s3a://datawarehouse360/customer360/payments", "parquet")

    # Read data from CustomerSegments table
    customer_segments_df = spark.read.jdbc(url=db_url, table="CustomerSegments", properties=db_properties)
    if check_df_not_empty(customer_segments_df, "CustomerSegments"):
        write_df_to_s3(customer_segments_df, f"s3a://datawarehouse360/customer360/customer_segments", "parquet")

    # Read data from SupportTickets table
    support_tickets_df = spark.read.jdbc(url=db_url, table="SupportTickets", properties=db_properties)
    if check_df_not_empty(support_tickets_df, "SupportTickets"):
        write_df_to_s3(support_tickets_df, f"s3a://datawarehouse360/customer360/support_tickets", "parquet")

    # Read data from CustomerPreferences table
    customer_preferences_df = spark.read.jdbc(url=db_url, table="CustomerPreferences", properties=db_properties)
    if check_df_not_empty(customer_preferences_df, "CustomerPreferences"):
        write_df_to_s3(customer_preferences_df, f"s3a://datawarehouse360/customer360/customer_preferences", "parquet")

    # Read data from LoyaltyProgram table
    loyalty_program_df = spark.read.jdbc(url=db_url, table="LoyaltyProgram", properties=db_properties)
    if check_df_not_empty(loyalty_program_df, "LoyaltyProgram"):
        write_df_to_s3(loyalty_program_df, f"s3a://datawarehouse360/customer360/loyalty_program", "parquet")

    print("Customer-360 data successfully written to S3.")

except Exception as e:
    print(f"Error processing customer data: {e}")
finally:
    spark.stop()