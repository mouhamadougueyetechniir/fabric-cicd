# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "4686d416-4390-4904-a577-8004d49ef863",
# META       "default_lakehouse_name": "lh_sales_bronze",
# META       "default_lakehouse_workspace_id": "1a1dce66-968e-4f51-b612-f6b856505b7c",
# META       "known_lakehouses": [
# META         {
# META           "id": "4686d416-4390-4904-a577-8004d49ef863"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Fabric Notebook fundamentals
# This course is dedicated to explore notebooks in fabric and how it is fully integrated in fabric ecosystem.


# MARKDOWN ********************

# ## Magic command in fabric notebooks
# * %%<language>
#     
#     * change language of the cell
#     * %% pyspark, %%spark, %%sql, %%html, %%sparkr
# 
# * %run
# 
#     * run others notebooks
#     * Reusable code
# 
# * %configure
#     * spark properties
#     * Default lakehouses
# 
# * %pip
#     * Manage libraries 
#     

# CELL ********************

%timeit
print("Hello world!")
%timeit

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%history

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### List magic commands
# We can list magic commands with the command `lsmagic`
# Have a looks to [Magics functions list](https://go.microsoft.com/fwlink/?linkid=2127618)

# CELL ********************

%lsmagic

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************


# MARKDOWN ********************

# ## Reading and write Data
# * Working with notebooks in lakehouse
# * What is a Dataframe
# * Reading files from Lakehouses into Dataframes
# * Displaying and inspecting data in different formats
# * Reading from Lakehouse tables into Dataframes

# CELL ********************

# df now is a Spark DataFrame containing CSV data from "Files/raw/sales/sales.csv".
df = spark.read.format("csv").option("header","true").load("Files/raw/sales/sales.csv")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Lakehouse Paths

# MARKDOWN ********************

# ### Azure Blob file System (ABFS)
# * Full ABFSS path into onelake
# * Works cross-workspace
# * Unambiguous reference

# CELL ********************

workspace = "ws_sales_dev"
lakehouse = "lh_sales_bronze"
filePath = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{lakehouse}.Lakehouse/Files/raw/sales/sales.csv"


df = spark.read.format("csv").option("header", "true").load(filePath)
display(df.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Relative Path
# * Path relative to current lakehouse
# * Resolved in notebook context
# * Simplest for data exploration
# 
# Example: Files/raw/sales/sales.csv

# MARKDOWN ********************

# ### File API
# * Runtime alias path
# * Still a logical path
# * Allows determining item type
# 
# Exemple:
# /lakehouse/default/Files/raw/sales/sales.csv

# CELL ********************

df.summary().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# save function create delta table in parquet in Tables space in Lakehouse

# MARKDOWN ********************

# ```spark
# (df.write
#     .format("delta")
#     .mode("overwrite")
#     .save("Tables/sales/sales")
# )
# ```

# CELL ********************

# MAGIC %%sql
# MAGIC DROP TABLE IF EXISTS sales

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
CREATE TABLE sales
USING DELTA
LOCATION 'Files/sales/sales'
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.read.format("csv").option("header","true").load("abfss://ws_sales_dev@onelake.dfs.fabric.microsoft.com/lh_sales_bronze.Lakehouse/Files/raw/sales/sales.csv")
display(df.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Data exploration
# * Understanding schemas and data types
# * Previewing data sets
# * Describing data using summary statistics
# * Ordering Data
# * Counting rows in data sets
# 


# MARKDOWN ********************

# ### Dataframe Schema and data types
# <mark>Schema defines the structure of a dataset</mark>
# * Columns names 
# * Data types
# * Nullability
# 
# <mark>Schema helps spot</mark>
# * missing columns
# * unexpected data types
# 
# <mark> we can inspect schema of a Dataframe df.printschema()</mark>

# MARKDOWN ********************

# ### Previewing data
# * Show first rows `display(df.limit(1000))`
# * Confirm data look correct


# MARKDOWN ********************

# <mark></mark>### Describing Data
# * Summary gives a sets of summary statistics

# CELL ********************

display(df.summary())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(df.summary(["count" ,"mean" ,"stddev" ,"min" ,"25%" ,"50%" ,"75%" ,"max"]))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Ordering Data
# * Arrange rows based on one or more columns
# * Identity extreme values and trends 
# *  Data can be ordered in ascending or descending order

# CELL ********************

display(
    df.orderBy(["category", "ListPrice"], ascending=[True, False]).limit(10)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import *

display(
    df.groupBy(desc("Category"),"ListPrice")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
