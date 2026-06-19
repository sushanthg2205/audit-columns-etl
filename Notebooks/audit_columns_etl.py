```python
# ============================================================
# Enterprise ETL Pipeline with Audit Column Defaulting
# Databricks + PySpark + Delta Lake
# ============================================================

from pyspark.sql.functions import *
from pyspark.sql.types import *

# ============================================================
# STEP 1 - Read Source Data
# ============================================================

df = spark.read.format("csv") \
    .option("header", True) \
    .option("inferSchema", False) \
    .load("/Volumes/main/default/customer_etl_volume/customers.csv")

print("Source Data")
display(df)

# ============================================================
# STEP 2 - Data Cleansing
# ============================================================

clean_df = df.withColumn(
    "salary",
    expr("try_cast(salary as int)")
)

clean_df = clean_df.withColumn(
    "age",
    expr("try_cast(age as int)")
)

clean_df = clean_df.fillna({
    "name": "UNKNOWN",
    "email": "noemail@company.com",
    "country": "NOT_AVAILABLE",
    "salary": 0,
    "age": 0
})

print("Cleaned Data")
display(clean_df)

# ============================================================
# STEP 3 - Apply Audit Columns
# ============================================================

audit_df = clean_df \
    .withColumn("created_date", current_timestamp()) \
    .withColumn("updated_date", current_timestamp()) \
    .withColumn("created_by", lit("ETL_PIPELINE")) \
    .withColumn("updated_by", lit("ETL_PIPELINE")) \
    .withColumn("batch_id", lit(1001)) \
    .withColumn("job_run_id", expr("uuid()")) \
    .withColumn("record_status", lit("ACTIVE")) \
    .withColumn("source_system", lit("CRM_SYSTEM")) \
    .withColumn("load_date", current_date())

print("Audit Columns Added")
display(audit_df)

# ============================================================
# STEP 4 - Business Transformation
# ============================================================

final_df = audit_df.withColumn(
    "customer_tier",
    when(col("salary") >= 8000, "GOLD")
    .when(col("salary") >= 5000, "SILVER")
    .otherwise("BRONZE")
)

print("Gold Layer Transformation")
display(final_df)

# ============================================================
# STEP 5 - Bronze Layer
# ============================================================

spark.sql("DROP TABLE IF EXISTS bronze_customers")

df.write \
    .mode("overwrite") \
    .format("delta") \
    .saveAsTable("bronze_customers")

print("Bronze Layer Created")

# ============================================================
# STEP 6 - Silver Layer
# ============================================================

spark.sql("DROP TABLE IF EXISTS silver_customers")

audit_df.write \
    .mode("overwrite") \
    .format("delta") \
    .saveAsTable("silver_customers")

print("Silver Layer Created")

# ============================================================
# STEP 7 - Gold Layer
# ============================================================

spark.sql("DROP TABLE IF EXISTS gold_customers")

final_df.write \
    .mode("overwrite") \
    .format("delta") \
    .saveAsTable("gold_customers")

print("Gold Layer Created")

# ============================================================
# STEP 8 - Validate Gold Data
# ============================================================

print("Gold Table Data")

display(
    spark.sql("""
    SELECT *
    FROM gold_customers
    """)
)

# ============================================================
# STEP 9 - Audit Validation
# ============================================================

print("Audit Validation")

display(
    spark.sql("""
    SELECT
        batch_id,
        created_by,
        record_status,
        COUNT(*) AS total_records
    FROM gold_customers
    GROUP BY
        batch_id,
        created_by,
        record_status
    """)
)

# ============================================================
# STEP 10 - Incremental Load
# ============================================================

incremental_df = spark.read.format("csv") \
    .option("header", True) \
    .option("inferSchema", False) \
    .load("/Volumes/main/default/customer_etl_volume/customers_incremental.csv")

print("Incremental Source Data")
display(incremental_df)

# ============================================================
# STEP 11 - Incremental Data Cleansing
# ============================================================

incremental_df = incremental_df.withColumn(
    "salary",
    expr("try_cast(salary as int)")
)

incremental_df = incremental_df.withColumn(
    "age",
    expr("try_cast(age as int)")
)

incremental_df = incremental_df.fillna({
    "salary": 0,
    "age": 0
})

# ============================================================
# STEP 12 - Incremental Audit Columns
# ============================================================

incremental_audit_df = incremental_df \
    .withColumn("created_date", current_timestamp()) \
    .withColumn("updated_date", current_timestamp()) \
    .withColumn("created_by", lit("INCREMENTAL_JOB")) \
    .withColumn("updated_by", lit("INCREMENTAL_JOB")) \
    .withColumn("batch_id", lit(1002)) \
    .withColumn("job_run_id", expr("uuid()")) \
    .withColumn("record_status", lit("ACTIVE")) \
    .withColumn("source_system", lit("CRM_SYSTEM")) \
    .withColumn("load_date", current_date())

print("Incremental Audit Data")
display(incremental_audit_df)

# ============================================================
# STEP 13 - Schema Alignment
# ============================================================

incremental_audit_df = incremental_audit_df \
    .withColumn("customer_id", col("customer_id").cast("string")) \
    .withColumn("age", col("age").cast("string"))

# ============================================================
# STEP 14 - Append Incremental Data
# ============================================================

incremental_audit_df.write \
    .mode("append") \
    .format("delta") \
    .saveAsTable("gold_customers")

print("Incremental Load Completed")

# ============================================================
# STEP 15 - Incremental Validation
# ============================================================

display(
    spark.sql("""
    SELECT
        batch_id,
        created_by,
        COUNT(*) AS total_records
    FROM gold_customers
    GROUP BY
        batch_id,
        created_by
    ORDER BY batch_id
    """)
)

# ============================================================
# STEP 16 - Customer Summary Dashboard Dataset
# ============================================================

customer_summary_df = spark.sql("""
SELECT
    customer_tier,
    COUNT(*) AS total_customers,
    AVG(salary) AS avg_salary
FROM gold_customers
GROUP BY customer_tier
""")

display(customer_summary_df)

print("ETL Pipeline Completed Successfully")
```
