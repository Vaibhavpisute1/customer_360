from airflow import DAG
from airflow.providers.amazon.aws.operators.emr import EmrAddStepsOperator
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.sensors.emr import EmrStepSensor
from datetime import timedelta, datetime
from airflow.utils.dates import days_ago
import logging

# Default arguments for the Customer-360 Comprehensive DAG
default_args = {
    'owner': 'data-engineering-team',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=10),
    'execution_timeout': timedelta(hours=4),
    'email': ['dataeng@company.com'],
}

# Define the Customer-360 Comprehensive DAG
dag = DAG(
    dag_id='customer_360_comprehensive_pipeline',
    default_args=default_args,
    description='Comprehensive Customer-360 Analytics Pipeline with RFM, CLV, Churn Analysis, and Business Intelligence',
    schedule_interval='0 2 * * *',  # Daily at 2 AM
    catchup=False,
    max_active_runs=1,
    tags=['customer-360', 'analytics', 'emr', 'spark', 'business-intelligence'],
)

# EMR Cluster Configuration
EMR_CLUSTER_ID = 'j-CUSTOMER360CLUSTER'  # Replace with your active EMR cluster ID
AWS_CONN_ID = 'aws_default'
S3_BUCKET_RAW = 'datawarehouse360'
S3_BUCKET_ANALYTICS = 'customer360analytics'

# Define Spark configurations for optimal performance
SPARK_CONFIG = [
    '--conf', 'spark.sql.adaptive.enabled=true',
    '--conf', 'spark.sql.adaptive.coalescePartitions.enabled=true',
    '--conf', 'spark.sql.adaptive.skewJoin.enabled=true',
    '--conf', 'spark.serializer=org.apache.spark.serializer.KryoSerializer',
    '--conf', 'spark.sql.execution.arrow.pyspark.enabled=true',
    '--conf', 'spark.dynamicAllocation.enabled=true',
    '--conf', 'spark.dynamicAllocation.minExecutors=2',
    '--conf', 'spark.dynamicAllocation.maxExecutors=20',
    '--driver-memory', '8G',
    '--executor-memory', '4G',
    '--executor-cores', '3',
]

# Stage 1: Customer Data Extraction from RDBMS to S3 Data Lake
CUSTOMER_RDBMS_TO_S3_STEP = [
    {
        'Name': 'Customer-360 RDBMS Data Extraction to S3',
        'ActionOnFailure': 'TERMINATE_JOB_FLOW',
        'HadoopJarStep': {
            'Jar': 'command-runner.jar',
            'Args': [
                'spark-submit',
                '--deploy-mode', 'client',
                '--master', 'yarn',
                '--jars', f's3://{S3_BUCKET_RAW}/jars/postgresql-42.6.0.jar,s3://{S3_BUCKET_RAW}/jars/mysql-connector-java-8.0.33.jar',
                '--py-files', f's3://{S3_BUCKET_RAW}/python/utils.zip',
            ] + SPARK_CONFIG + [
                f's3://{S3_BUCKET_RAW}/python/customer_360_rdbms_to_s3.py',
            ],
        },
    }
]

# Stage 2: S3 Data Lake to Hive Data Warehouse Transformation
CUSTOMER_S3_TO_HIVE_STEP = [
    {
        'Name': 'Customer-360 S3 to Hive Data Warehouse Transformation',
        'ActionOnFailure': 'TERMINATE_JOB_FLOW',
        'HadoopJarStep': {
            'Jar': 'command-runner.jar',
            'Args': [
                'spark-submit',
                '--deploy-mode', 'client',
                '--master', 'yarn',
                '--py-files', f's3://{S3_BUCKET_RAW}/python/utils.zip',
            ] + SPARK_CONFIG + [
                f's3://{S3_BUCKET_RAW}/python/customer_360_s3_to_hive.py',
            ],
        },
    }
]

# Stage 3: Comprehensive Customer Analytics and Business Intelligence
CUSTOMER_COMPREHENSIVE_ANALYTICS_STEP = [
    {
        'Name': 'Customer-360 Comprehensive Analytics and BI Reports',
        'ActionOnFailure': 'CONTINUE',
        'HadoopJarStep': {
            'Jar': 'command-runner.jar',
            'Args': [
                'spark-submit',
                '--deploy-mode', 'client',
                '--master', 'yarn',
                '--py-files', f's3://{S3_BUCKET_RAW}/python/utils.zip',
            ] + SPARK_CONFIG + [
                f's3://{S3_BUCKET_RAW}/python/customer_360_comprehensive_analytics.py',
            ],
        },
    }
]

# Stage 4: Advanced Customer Segmentation and Predictive Analytics
CUSTOMER_ADVANCED_SEGMENTATION_STEP = [
    {
        'Name': 'Customer-360 Advanced Segmentation and Predictive Analytics',
        'ActionOnFailure': 'CONTINUE',
        'HadoopJarStep': {
            'Jar': 'command-runner.jar',
            'Args': [
                'spark-submit',
                '--deploy-mode', 'client',
                '--master', 'yarn',
                '--packages', 'org.apache.spark:spark-mllib_2.12:3.4.0',
                '--py-files', f's3://{S3_BUCKET_RAW}/python/utils.zip,s3://{S3_BUCKET_RAW}/python/ml_models.zip',
            ] + SPARK_CONFIG + [
                f's3://{S3_BUCKET_RAW}/python/customer_360_advanced_ml_segmentation.py',
            ],
        },
    }
]

# Stage 5: Customer Journey Analytics and Attribution Modeling
CUSTOMER_JOURNEY_ANALYTICS_STEP = [
    {
        'Name': 'Customer-360 Journey Analytics and Attribution Modeling',
        'ActionOnFailure': 'CONTINUE',
        'HadoopJarStep': {
            'Jar': 'command-runner.jar',
            'Args': [
                'spark-submit',
                '--deploy-mode', 'client',
                '--master', 'yarn',
                '--py-files', f's3://{S3_BUCKET_RAW}/python/utils.zip',
            ] + SPARK_CONFIG + [
                f's3://{S3_BUCKET_RAW}/python/customer_360_journey_analytics.py',
            ],
        },
    }
]

# Stage 6: Real-time Customer Insights and KPI Dashboards
CUSTOMER_REALTIME_INSIGHTS_STEP = [
    {
        'Name': 'Customer-360 Real-time Insights and KPI Dashboard Generation',
        'ActionOnFailure': 'CONTINUE',
        'HadoopJarStep': {
            'Jar': 'command-runner.jar',
            'Args': [
                'spark-submit',
                '--deploy-mode', 'client',
                '--master', 'yarn',
                '--py-files', f's3://{S3_BUCKET_RAW}/python/utils.zip',
            ] + SPARK_CONFIG + [
                f's3://{S3_BUCKET_RAW}/python/customer_360_realtime_insights.py',
            ],
        },
    }
]

# Python function for data quality validation
def validate_pipeline_execution(**context):
    """
    Validates the successful execution of all pipeline stages
    and performs comprehensive data quality checks
    """
    import boto3
    from botocore.exceptions import ClientError
    
    s3_client = boto3.client('s3')
    
    # Define expected output paths for validation
    validation_paths = [
        f'customer360/raw_data/customers/',
        f'customer360/raw_data/transactions/',
        f'customer360/raw_data/products/',
        f'customer360/raw_data/orders/',
        f'customer360/analytics_reports/customer_360_dashboard/',
        f'customer360/analytics_reports/customer_lifetime_value/',
        f'customer360/analytics_reports/rfm_analysis/',
        f'customer360/analytics_reports/churn_prediction/',
        f'customer360/analytics_reports/geographic_performance/',
        f'customer360/analytics_reports/product_affinity_matrix/',
        f'customer360/ml_models/customer_segmentation/',
        f'customer360/journey_analytics/customer_touchpoints/',
        f'customer360/realtime_insights/kpi_dashboard/',
    ]
    
    validation_results = []
    
    for path in validation_paths:
        try:
            response = s3_client.list_objects_v2(
                Bucket=S3_BUCKET_ANALYTICS,
                Prefix=path,
                MaxKeys=1
            )
            
            if 'Contents' in response:
                validation_results.append(f"✅ {path}: Data exists")
                logging.info(f"Validation successful for path: {path}")
            else:
                validation_results.append(f"⚠️  {path}: No data found")
                logging.warning(f"Validation warning for path: {path}")
                
        except ClientError as e:
            validation_results.append(f"❌ {path}: Error - {str(e)}")
            logging.error(f"Validation error for path {path}: {str(e)}")
    
    # Log validation summary
    logging.info("Pipeline Validation Summary:")
    for result in validation_results:
        logging.info(result)
    
    # Check for critical failures
    critical_paths = ['customer360/raw_data/', 'customer360/analytics_reports/']
    critical_failures = [r for r in validation_results if any(cp in r for cp in critical_paths) and '❌' in r]
    
    if critical_failures:
        raise Exception(f"Critical pipeline failures detected: {critical_failures}")
    
    return "Pipeline validation completed successfully"

# Python function for cleanup and maintenance
def cleanup_and_maintenance(**context):
    """
    Performs cleanup of temporary files and maintenance tasks
    """
    import boto3
    from datetime import datetime, timedelta
    
    s3_client = boto3.client('s3')
    
    # Cleanup temporary files older than 7 days
    cleanup_prefixes = [
        'customer360/temp/',
        'customer360/staging/',
        'customer360/logs/',
    ]
    
    cutoff_date = datetime.now() - timedelta(days=7)
    
    for prefix in cleanup_prefixes:
        try:
            response = s3_client.list_objects_v2(
                Bucket=S3_BUCKET_ANALYTICS,
                Prefix=prefix
            )
            
            if 'Contents' in response:
                objects_to_delete = []
                for obj in response['Contents']:
                    if obj['LastModified'].replace(tzinfo=None) < cutoff_date:
                        objects_to_delete.append({'Key': obj['Key']})
                
                if objects_to_delete:
                    s3_client.delete_objects(
                        Bucket=S3_BUCKET_ANALYTICS,
                        Delete={'Objects': objects_to_delete}
                    )
                    logging.info(f"Cleaned up {len(objects_to_delete)} objects from {prefix}")
                    
        except Exception as e:
            logging.warning(f"Cleanup warning for {prefix}: {str(e)}")
    
    return "Cleanup and maintenance completed"

# Define DAG tasks
start_pipeline = DummyOperator(
    task_id='start_customer_360_pipeline',
    dag=dag,
)

# Stage 1: RDBMS to S3 Data Extraction
rdbms_to_s3_extraction = EmrAddStepsOperator(
    task_id='customer_rdbms_to_s3_extraction',
    job_flow_id=EMR_CLUSTER_ID,
    steps=CUSTOMER_RDBMS_TO_S3_STEP,
    aws_conn_id=AWS_CONN_ID,
    dag=dag,
)

# Wait for Stage 1 completion
wait_rdbms_to_s3 = EmrStepSensor(
    task_id='wait_rdbms_to_s3_completion',
    job_flow_id=EMR_CLUSTER_ID,
    step_id="{{ task_instance.xcom_pull(task_ids='customer_rdbms_to_s3_extraction', key='return_value')[0] }}",
    aws_conn_id=AWS_CONN_ID,
    poke_interval=60,
    timeout=7200,  # 2 hours
    dag=dag,
)

# Stage 2: S3 to Hive Transformation
s3_to_hive_transformation = EmrAddStepsOperator(
    task_id='customer_s3_to_hive_transformation',
    job_flow_id=EMR_CLUSTER_ID,
    steps=CUSTOMER_S3_TO_HIVE_STEP,
    aws_conn_id=AWS_CONN_ID,
    dag=dag,
)

# Wait for Stage 2 completion
wait_s3_to_hive = EmrStepSensor(
    task_id='wait_s3_to_hive_completion',
    job_flow_id=EMR_CLUSTER_ID,
    step_id="{{ task_instance.xcom_pull(task_ids='customer_s3_to_hive_transformation', key='return_value')[0] }}",
    aws_conn_id=AWS_CONN_ID,
    poke_interval=60,
    timeout=7200,  # 2 hours
    dag=dag,
)

# Stage 3: Comprehensive Analytics
comprehensive_analytics = EmrAddStepsOperator(
    task_id='customer_comprehensive_analytics',
    job_flow_id=EMR_CLUSTER_ID,
    steps=CUSTOMER_COMPREHENSIVE_ANALYTICS_STEP,
    aws_conn_id=AWS_CONN_ID,
    dag=dag,
)

# Stage 4: Advanced ML Segmentation
advanced_segmentation = EmrAddStepsOperator(
    task_id='customer_advanced_ml_segmentation',
    job_flow_id=EMR_CLUSTER_ID,
    steps=CUSTOMER_ADVANCED_SEGMENTATION_STEP,
    aws_conn_id=AWS_CONN_ID,
    dag=dag,
)

# Stage 5: Journey Analytics
journey_analytics = EmrAddStepsOperator(
    task_id='customer_journey_analytics',
    job_flow_id=EMR_CLUSTER_ID,
    steps=CUSTOMER_JOURNEY_ANALYTICS_STEP,
    aws_conn_id=AWS_CONN_ID,
    dag=dag,
)

# Stage 6: Real-time Insights
realtime_insights = EmrAddStepsOperator(
    task_id='customer_realtime_insights',
    job_flow_id=EMR_CLUSTER_ID,
    steps=CUSTOMER_REALTIME_INSIGHTS_STEP,
    aws_conn_id=AWS_CONN_ID,
    dag=dag,
)

# Data Quality Validation
pipeline_validation = PythonOperator(
    task_id='validate_pipeline_execution',
    python_callable=validate_pipeline_execution,
    provide_context=True,
    dag=dag,
)

# Cleanup and Maintenance
cleanup_maintenance = PythonOperator(
    task_id='cleanup_and_maintenance',
    python_callable=cleanup_and_maintenance,
    provide_context=True,
    dag=dag,
)

# End of pipeline
end_pipeline = DummyOperator(
    task_id='end_customer_360_pipeline',
    dag=dag,
)

# Define complex task dependencies
# Sequential stages with parallel analytics processing
start_pipeline >> rdbms_to_s3_extraction >> wait_rdbms_to_s3 >> s3_to_hive_transformation >> wait_s3_to_hive

# Parallel analytics processing after data warehouse setup
wait_s3_to_hive >> [comprehensive_analytics, advanced_segmentation, journey_analytics]

# Real-time insights depends on comprehensive analytics completion
comprehensive_analytics >> realtime_insights

# All analytics tasks must complete before validation
[comprehensive_analytics, advanced_segmentation, journey_analytics, realtime_insights] >> pipeline_validation

# Cleanup runs after validation
pipeline_validation >> cleanup_maintenance >> end_pipeline

# Additional parallel dependencies for optimization
# Advanced segmentation can run in parallel with journey analytics
# but both need comprehensive analytics base data
comprehensive_analytics >> [advanced_segmentation, journey_analytics]

# Optional: If you want to run cleanup in parallel with some tasks
# [pipeline_validation, realtime_insights] >> cleanup_maintenance