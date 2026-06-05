# Databricks notebook source
# MAGIC %md
# MAGIC # Digital Transformation Project - Bicycle Company Analytics
# MAGIC ## Bronze → Silver → Gold Pipeline (PySpark)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. BRONZE LAYER - Raw Data Ingestion

# COMMAND ----------

# Create catalog and schemas
spark.sql("CREATE CATALOG IF NOT EXISTS bike_project")
spark.sql("CREATE SCHEMA IF NOT EXISTS bike_project.bronze")

volume_path = "/Volumes/workspace/default/my_data"

files = {
    "bronze_erp_customers": f"{volume_path}/datasets/source_erp/CUST_AZ12.csv",
    "bronze_erp_locations": f"{volume_path}/datasets/source_erp/LOC_A101.csv",
    "bronze_erp_categories": f"{volume_path}/datasets/source_erp/PX_CAT_G1V2.csv",
    "bronze_crm_cust_info": f"{volume_path}/datasets/source_crm/cust_info.csv",
    "bronze_crm_product_info": f"{volume_path}/datasets/source_crm/prd_info.csv",
    "bronze_crm_sales": f"{volume_path}/datasets/source_crm/sales_details.csv"
}
for table, path in files.items():
    df = spark.read.option("header", True).option("inferSchema", True).csv(path)
    df.write.format("delta").mode("overwrite").saveAsTable(f"bike_project.bronze.{table}")
    print(f"✅ Created {table} ({df.count()} rows)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. SILVER LAYER - Data Cleaning & Enrichment

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS bike_project.silver")

from pyspark.sql.functions import (
    col, trim, concat_ws, coalesce, when, floor, datediff, current_date,
    regexp_extract, substring, to_date, date_add, lit, row_number, upper,
    abs, len, lead, isnan, sum as _sum, avg, round, min, max, countDistinct, trunc,
    count as _count
)
from pyspark.sql.window import Window
from pyspark.sql.types import IntegerType, DateType

# --- SILVER CRM CUSTOMERS ---

df_bronze_cust = spark.table("bike_project.bronze.bronze_crm_cust_info")

# Deduplicate: keep latest record per cst_id
window_spec = Window.partitionBy("cst_id").orderBy(col("cst_create_date").desc())
silver_crm_cust = (
    df_bronze_cust
    .filter(col("cst_id").isNotNull())
    .withColumn("rn", row_number().over(window_spec))
    .filter(col("rn") == 1)
    .drop("rn")
    .select(
        col("cst_id"),
        col("cst_key"),
        trim(col("cst_firstname")).alias("cst_firstname"),
        trim(col("cst_lastname")).alias("cst_lastname"),
        when(upper(trim(col("cst_marital_status"))) == "S", "Single")
        .when(upper(trim(col("cst_marital_status"))) == "M", "Married")
        .otherwise("n/a").alias("cst_marital_status"),
        when(upper(trim(col("cst_gndr"))) == "F", "Female")
        .when(upper(trim(col("cst_gndr"))) == "M", "Male")
        .otherwise("n/a").alias("cst_gndr"),
        col("cst_create_date")
    )
)

silver_crm_cust.write.format("delta").mode("overwrite").saveAsTable("bike_project.silver.crm_cust_info")
print(f"✅ silver.crm_cust_info created ({silver_crm_cust.count()} rows)")

# --- SILVER CRM PRODUCTS ---

df_bronze_prd = spark.table("bike_project.bronze.bronze_crm_product_info")

window_prd = Window.partitionBy("prd_key").orderBy("prd_start_dt")
silver_crm_prd = (
    df_bronze_prd
    .select(
        col("prd_id"),
        regexp_replace(substring(col("prd_key"), 1, 5), "-", "_").alias("cat_id"),
        substring(col("prd_key"), 7, len(col("prd_key"))).alias("prd_key"),
        col("prd_nm"),
        coalesce(col("prd_cost"), lit(0)).alias("prd_cost"),
        when(upper(trim(col("prd_line"))) == "M", "Mountain")
        .when(upper(trim(col("prd_line"))) == "R", "Road")
        .when(upper(trim(col("prd_line"))) == "S", "Other Sales")
        .when(upper(trim(col("prd_line"))) == "T", "Touring")
        .otherwise("n/a").alias("prd_line"),
        col("prd_start_dt").cast(DateType()).alias("prd_start_dt"),
        date_add(
            lead("prd_start_dt").over(window_prd),
            -1
        ).cast(DateType()).alias("prd_end_dt")
    )
)

silver_crm_prd.write.format("delta").mode("overwrite").saveAsTable("bike_project.silver.crm_prd_info")
print(f"✅ silver.crm_prd_info created ({silver_crm_prd.count()} rows)")

# --- SILVER CRM SALES ---

def parse_date_yyyymmdd(expr):
    str_expr = expr.cast("string")
    return (
        when((expr == 0) | (len(str_expr) != 8), lit(None))
        .otherwise(to_date(str_expr, "yyyyMMdd"))
    )

df_bronze_sales = spark.table("bike_project.bronze.bronze_crm_sales")
silver_crm_sales = (
    df_bronze_sales
    .select(
        col("sls_ord_num"),
        col("sls_prd_key"),
        col("sls_cust_id"),
        parse_date_yyyymmdd(col("sls_order_dt")).alias("sls_order_dt"),
        parse_date_yyyymmdd(col("sls_ship_dt")).alias("sls_ship_dt"),
        parse_date_yyyymmdd(col("sls_due_dt")).alias("sls_due_dt"),
        when(
            (col("sls_sales").isNull()) | (col("sls_sales") <= 0) | (col("sls_sales") != col("sls_quantity") * abs(col("sls_price"))),
            col("sls_quantity") * abs(col("sls_price"))
        ).otherwise(col("sls_sales")).alias("sls_sales"),
        col("sls_quantity"),
        when(
            (col("sls_price").isNull()) | (col("sls_price") <= 0),
            col("sls_sales") / when(col("sls_quantity") == 0, lit(None)).otherwise(col("sls_quantity"))
        ).otherwise(col("sls_price")).alias("sls_price")
    )
)

silver_crm_sales.write.format("delta").mode("overwrite").saveAsTable("bike_project.silver.crm_sales_details")
print(f"✅ silver.crm_sales_details created ({silver_crm_sales.count()} rows)")

# --- SILVER ERP CUSTOMER ---

df_bronze_erp_cust = spark.table("bike_project.bronze.bronze_erp_customers")
silver_erp_cust = (
    df_bronze_erp_cust
    .select(
        when(col("cid").startswith("NAS"), substring(col("cid"), 4, len(col("cid"))))
        .otherwise(col("cid")).alias("cid"),
        when(col("bdate") > current_date(), lit(None))
        .otherwise(col("bdate")).alias("bdate"),
        when(upper(trim(col("gen"))).isin("F", "FEMALE"), "Female")
        .when(upper(trim(col("gen"))).isin("M", "MALE"), "Male")
        .otherwise("n/a").alias("gen")
    )
)

silver_erp_cust.write.format("delta").mode("overwrite").saveAsTable("bike_project.silver.erp_cust_az12")
print(f"✅ silver.erp_cust_az12 created ({silver_erp_cust.count()} rows)")

# --- SILVER ERP LOCATIONS ---

df_bronze_erp_loc = spark.table("bike_project.bronze.bronze_erp_locations")
silver_erp_loc = (
    df_bronze_erp_loc
    .select(
        regexp_replace(col("cid"), "-", "").alias("cid"),
        when(trim(col("cntry")) == "DE", "Germany")
        .when(trim(col("cntry")).isin("US", "USA"), "United States")
        .when((trim(col("cntry")) == "") | col("cntry").isNull(), "n/a")
        .otherwise(trim(col("cntry"))).alias("cntry")
    )
)

silver_erp_loc.write.format("delta").mode("overwrite").saveAsTable("bike_project.silver.erp_loc_a101")
print(f"✅ silver.erp_loc_a101 created ({silver_erp_loc.count()} rows)")

# --- SILVER ERP CATEGORIES ---

df_bronze_erp_cat = spark.table("bike_project.bronze.bronze_erp_categories")
silver_erp_cat = (
    df_bronze_erp_cat
    .select(
        col("id"),
        col("cat"),
        col("subcat"),
        col("maintenance")
    )
)

silver_erp_cat.write.format("delta").mode("overwrite").saveAsTable("bike_project.silver.erp_px_cat_g1v2")
print(f"✅ silver.erp_px_cat_g1v2 created ({silver_erp_cat.count()} rows)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. GOLD LAYER - Star Schema (Dimensions & Fact)

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS bike_project.gold")

# --- GOLD DIM CUSTOMERS ---

silver_crm_cust = spark.table("bike_project.silver.crm_cust_info")
silver_erp_cust = spark.table("bike_project.silver.erp_cust_az12")
silver_erp_loc = spark.table("bike_project.silver.erp_loc_a101")

gold_dim_customers = (
    silver_crm_cust.alias("ci")
    .join(
        silver_erp_cust.alias("ca"),
        col("ci.cst_key") == col("ca.cid"),
        "left"
    )
    .join(
        silver_erp_loc.alias("la"),
        col("ci.cst_key") == col("la.cid"),
        "left"
    )
    .select(
        col("ci.cst_id").alias("customer_id"),
        col("ci.cst_key").alias("customer_number"),
        col("ci.cst_firstname").alias("first_name"),
        col("ci.cst_lastname").alias("last_name"),
        col("la.cntry").alias("country"),
        col("ci.cst_marital_status").alias("marital_status"),
        when(col("ci.cst_gndr") != "n/a", col("ci.cst_gndr"))
        .otherwise(coalesce(col("ca.gen"), lit("n/a"))).alias("gender"),
        col("ca.bdate").alias("birthdate"),
        col("ci.cst_create_date").alias("create_date")
    )
    .withColumn("customer_key", row_number().over(Window.orderBy("customer_id")))
)

gold_dim_customers.write.format("delta").mode("overwrite").saveAsTable("bike_project.gold.dim_customers")
print(f"✅ gold.dim_customers created ({gold_dim_customers.count()} rows)")

# --- GOLD DIM PRODUCTS ---

silver_crm_prd = spark.table("bike_project.silver.crm_prd_info")
silver_erp_cat = spark.table("bike_project.silver.erp_px_cat_g1v2")

gold_dim_products = (
    silver_crm_prd.alias("pn")
    .join(
        silver_erp_cat.alias("pc"),
        col("pn.cat_id") == col("pc.id"),
        "left"
    )
    .filter(col("pn.prd_end_dt").isNull())
    .select(
        col("pn.prd_id").alias("product_id"),
        col("pn.prd_key").alias("product_number"),
        col("pn.prd_nm").alias("product_name"),
        col("pn.cat_id").alias("category_id"),
        col("pc.cat").alias("category"),
        col("pc.subcat").alias("subcategory"),
        col("pc.maintenance").alias("maintenance"),
        col("pn.prd_cost").alias("cost"),
        col("pn.prd_line").alias("product_line"),
        col("pn.prd_start_dt").alias("start_date")
    )
    .withColumn("product_key", row_number().over(Window.orderBy("start_date", "product_number")))
)

gold_dim_products.write.format("delta").mode("overwrite").saveAsTable("bike_project.gold.dim_products")
print(f"✅ gold.dim_products created ({gold_dim_products.count()} rows)")

# --- GOLD FACT SALES ---

silver_sales = spark.table("bike_project.silver.crm_sales_details")

gold_fact_sales = (
    silver_sales.alias("sd")
    .join(
        gold_dim_products.alias("pr"),
        col("sd.sls_prd_key") == col("pr.product_number"),
        "left"
    )
    .join(
        gold_dim_customers.alias("cu"),
        col("sd.sls_cust_id") == col("cu.customer_id"),
        "left"
    )
    .select(
        col("sd.sls_ord_num").alias("order_number"),
        col("pr.product_key").alias("product_key"),
        col("cu.customer_key").alias("customer_key"),
        col("sd.sls_order_dt").alias("order_date"),
        col("sd.sls_ship_dt").alias("shipping_date"),
        col("sd.sls_due_dt").alias("due_date"),
        col("sd.sls_sales").alias("sales_amount"),
        col("sd.sls_quantity").alias("quantity"),
        col("sd.sls_price").alias("price")
    )
)

gold_fact_sales.write.format("delta").mode("overwrite").saveAsTable("bike_project.gold.fact_sales")
print(f"✅ gold.fact_sales created ({gold_fact_sales.count()} rows)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Analytics Queries

# COMMAND ----------

# Top 10 customers by revenue
spark.sql("""
SELECT customer_key, first_name, last_name, country, SUM(sales_amount) AS total_revenue
FROM bike_project.gold.fact_sales f
JOIN bike_project.gold.dim_customers c ON f.customer_key = c.customer_key
GROUP BY customer_key, first_name, last_name, country
ORDER BY total_revenue DESC
LIMIT 10
""").show()

# COMMAND ----------

# Monthly revenue trend
spark.sql("""
SELECT TRUNC(order_date, 'MM') AS month, SUM(sales_amount) AS revenue, COUNT(DISTINCT order_number) AS orders
FROM bike_project.gold.fact_sales
GROUP BY TRUNC(order_date, 'MM')
ORDER BY month
""").show()

# COMMAND ----------

# Revenue by category
spark.sql("""
SELECT category, SUM(sales_amount) AS revenue, SUM(quantity) AS units_sold
FROM bike_project.gold.fact_sales f
JOIN bike_project.gold.dim_products p ON f.product_key = p.product_key
GROUP BY category
ORDER BY revenue DESC
""").show()
