# Databricks notebook source
# MAGIC %md
# MAGIC # Upload CSVs to Databricks DBFS
# MAGIC Run this first before the main pipeline notebook.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Method 1: Upload via UI (easiest)
# MAGIC 1. In Databricks, go to **Data** tab → **Add Data** → **Upload Files**
# MAGIC 2. Drag & drop all 6 CSV files from your local `datasets/` folder
# MAGIC 3. Databricks will create a table for each file under `default` schema
# MAGIC 4. Then edit the Bronze layer read paths to:
# MAGIC    ```python
# MAGIC    df_erp_cust = spark.read.table("cust_az12")  # auto-generated table name
# MAGIC    ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Method 2: Upload to DBFS via dbutils (programmatic)
# MAGIC """
# MAGIC Upload CSVs to a Databricks volume or DBFS.
# MAGIC Prerequisite: Have the CSV files accessible in your environment.
# MAGIC """

# COMMAND ----------

# Create directories
dbutils.fs.mkdirs("dbfs:/FileStore/datasets/source_erp")
dbutils.fs.mkdirs("dbfs:/FileStore/datasets/source_crm")

# COMMAND ----------

# Upload ERP files (run each cell)
dbutils.fs.cp("file:/datasets/source_erp/CUST_AZ12.csv", "dbfs:/FileStore/datasets/source_erp/CUST_AZ12.csv")
dbutils.fs.cp("file:/datasets/source_erp/LOC_A101.csv", "dbfs:/FileStore/datasets/source_erp/LOC_A101.csv")
dbutils.fs.cp("file:/datasets/source_erp/PX_CAT_G1V2.csv", "dbfs:/FileStore/datasets/source_erp/PX_CAT_G1V2.csv")

# COMMAND ----------

# Upload CRM files
dbutils.fs.cp("file:/datasets/source_crm/cust_info.csv", "dbfs:/FileStore/datasets/source_crm/cust_info.csv")
dbutils.fs.cp("file:/datasets/source_crm/prd_info.csv", "dbfs:/FileStore/datasets/source_crm/prd_info.csv")
dbutils.fs.cp("file:/datasets/source_crm/sales_details.csv", "dbfs:/FileStore/datasets/source_crm/sales_details.csv")

# COMMAND ----------

# Verify upload
display(dbutils.fs.ls("dbfs:/FileStore/datasets/source_erp"))
display(dbutils.fs.ls("dbfs:/FileStore/datasets/source_crm"))

# COMMAND ----------

# Read a sample to confirm
df_check = spark.read.option("header", True).csv("dbfs:/FileStore/datasets/source_crm/sales_details.csv")
display(df_check.limit(5))
