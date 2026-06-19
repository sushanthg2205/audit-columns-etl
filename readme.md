\# Enterprise ETL Pipeline with Audit Column Defaulting using Databricks



\## Project Overview



This project demonstrates an enterprise-grade ETL pipeline built using Databricks, PySpark, SQL, and Delta Lake.



The pipeline ingests customer data from CSV files stored in Databricks Volumes, performs data cleansing, applies audit columns, implements business transformations, and loads data into Bronze, Silver, and Gold layers following the Medallion Architecture.



The project also demonstrates incremental loading, audit tracking, schema validation, and reporting-ready datasets.



\---



\## Architecture



Source CSV Files

&#x20;       |

&#x20;       v

Bronze Layer (Raw Data)

&#x20;       |

&#x20;       v

Silver Layer (Cleaned + Audit Columns)

&#x20;       |

&#x20;       v

Gold Layer (Business Transformations)

&#x20;       |

&#x20;       v

Dashboard \& Analytics



\---



\## Technologies Used



\- Databricks

\- PySpark

\- Delta Lake

\- SQL

\- Unity Catalog Volumes

\- Delta Tables



\---



\## Dataset



\### customers.csv



Contains customer information:



| Column | Description |

|----------|-------------|

| customer\_id | Unique customer identifier |

| name | Customer name |

| email | Customer email |

| age | Customer age |

| country | Customer country |

| salary | Customer salary |



\---



\## ETL Workflow



\### Step 1: Data Ingestion



Customer data is loaded from Databricks Volume.



```python

df = spark.read.format("csv") \\

&#x20;   .option("header", True) \\

&#x20;   .load("/Volumes/main/default/customer\_etl\_volume/customers.csv")

```



\---



\### Step 2: Data Cleansing



Performed:



\- Null handling

\- Default value replacement

\- Data type standardization

\- Malformed data handling using try\_cast()



Example:



```python

clean\_df = df.withColumn(

&#x20;   "salary",

&#x20;   expr("try\_cast(salary as int)")

)

```



\---



\### Step 3: Audit Column Defaulting



The following audit columns are automatically generated:



| Audit Column | Purpose |

|-------------|---------|

| created\_date | Record creation timestamp |

| updated\_date | Record update timestamp |

| created\_by | ETL process name |

| updated\_by | Update process name |

| batch\_id | Batch tracking |

| job\_run\_id | Unique execution identifier |

| record\_status | Record state |

| source\_system | Data source |

| load\_date | Load date |



Example:



```python

.withColumn("created\_date", current\_timestamp())

.withColumn("batch\_id", lit(1001))

```



\---



\### Step 4: Business Transformation



Customer segmentation based on salary:



| Salary Range | Tier |

|-------------|------|

| >= 8000 | GOLD |

| >= 5000 | SILVER |

| < 5000 | BRONZE |



Example:



```python

when(col("salary") >= 8000, "GOLD")

```



\---



\## Medallion Architecture



\### Bronze Layer



Raw source data.



Table:



```sql

bronze\_customers

```



\---



\### Silver Layer



Cleaned and validated data with audit columns.



Table:



```sql

silver\_customers

```



\---



\### Gold Layer



Business-ready data with customer tier classification.



Table:



```sql

gold\_customers

```



\---



\## Incremental Load



The project demonstrates incremental loading using:



```text

customers\_incremental.csv

```



Features:



\- New customer ingestion

\- Batch tracking

\- Audit metadata generation

\- Delta append operations



Batch IDs:



| Batch ID | Description |

|-----------|------------|

| 1001 | Initial Load |

| 1002 | Incremental Load |



\---



\## Data Quality Checks



Implemented validations:



\### Null Validation



```sql

SELECT \*

FROM gold\_customers

WHERE salary IS NULL

```



\### Audit Validation



```sql

SELECT

batch\_id,

created\_by,

COUNT(\*)

FROM gold\_customers

GROUP BY batch\_id, created\_by

```



\---



\## Dashboard Reporting



Business summary generated using:



```sql

SELECT

customer\_tier,

COUNT(\*) total\_customers,

AVG(salary) avg\_salary

FROM gold\_customers

GROUP BY customer\_tier

```



Visualization:



\- Bar Chart

\- Customer Tier Distribution

\- Average Salary Analysis



\---



\## Screenshots



Project screenshots stored under:



```text

screenshots/

```



Contents:



\- source\_data.png

\- schema.png

\- clean\_data.png

\- audit\_columns.png

\- gold\_layer.png

\- gold\_table.png

\- audit\_validation.png

\- incremental\_source.png

\- incremental\_transformed.png

\- incremental\_validation.png

\- customer\_summary.png



\---



\## Key Features



\- ETL Pipeline Development

\- Audit Column Defaulting

\- Delta Lake Integration

\- Incremental Loading

\- Medallion Architecture

\- Data Cleansing

\- Schema Validation

\- Data Quality Checks

\- Business Reporting



\---



\## Resume Highlights



\- Developed enterprise ETL pipelines using Databricks and PySpark.

\- Implemented audit column defaulting and batch tracking.

\- Designed Bronze-Silver-Gold architecture using Delta Lake.

\- Built incremental loading framework with audit validation.

\- Applied data cleansing and schema standardization techniques.

\- Created business-ready reporting datasets and dashboards.



\---



\## Future Enhancements



\- Slowly Changing Dimensions (SCD Type 2)

\- CDC (Change Data Capture)

\- Delta MERGE Operations

\- Workflow Scheduling

\- Data Quality Framework

\- Automated Monitoring and Alerting



\---



\## Author



Sushanth Reddy

Data Engineering Portfolio Project

