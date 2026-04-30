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

# # Créer une architecture en médaillon dans un environnement Microsoft Fabric Lakehouse
# Dans cet exercice, vous allez créer une architecture de médaillon dans un environnement Fabric (lakehouse) à l'aide de notebooks. Vous créerez un espace de travail, un environnement (lakehouse), importerez des données dans la couche bronze, les transformerez et les chargerez dans la table Delta argent, puis les transformerez à nouveau et les chargerez dans les tables Delta or. Enfin, vous explorerez le modèle sémantique et créerez des relations.

# CELL ********************

df = spark.read.format("csv").option("header","true").load("Files/raw/orders/*.csv")
# df now is a Spark DataFrame containing CSV data from "Files/raw/orders/2019.csv".
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.types import *
    
# Create the schema for the table
orderSchema = StructType([
    StructField("SalesOrderNumber", StringType()),
    StructField("SalesOrderLineNumber", IntegerType()),
    StructField("OrderDate", DateType()),
    StructField("CustomerName", StringType()),
    StructField("Email", StringType()),
    StructField("Item", StringType()),
    StructField("Quantity", IntegerType()),
    StructField("UnitPrice", FloatType()),
    StructField("Tax", FloatType())
    ])
    
# Import all files from bronze folder of lakehouse
df = spark.read.format("csv").option("header", "false").schema(orderSchema).load("Files/raw/orders/*.csv")
    
# Display the first 10 rows of the dataframe to preview your data
display(df.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Ajout des colonnes pour la validation et le nettoyage des données , en utilisant un dataframe PySpark pour ajouter des colonnes et mettre à jour les valeurs de certaines colonnes existantes. Utilisez le bouton « + Code » pour ajouter un nouveau bloc de code et insérez le code suivant dans la cellule :

# CELL ********************

from pyspark.sql.functions import when, lit, current_timestamp, input_file_name, col

# Add columns FileName, IsFlagged, CreateTS, and ModifiedTS
df = (
    df.withColumn("FileName", input_file_name())
      .withColumn("IsFlagged", when(col("OrderDate") < "2019-08-01", True).otherwise(False))
      .withColumn("createdTS", current_timestamp())
      .withColumn("ModifiedTS", current_timestamp())
)

display(df.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Update CustomerName to "Unknown" if CustomerName null or empty


# CELL ********************

isCustomerNameNullOrEmpty = (col("CustomerName").isNull() | (col("CustomerName") == ""))
df = df.withColumn("CustomerName", when(isCustomerNameNullOrEmpty, lit("Unknown")).otherwise( col("CustomerName")))
display(df.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Définition du schéma de la table sales_silver dans la base de données sales en utilisant le format Delta Lake.

# CELL ********************

from pyspark.sql.types import *
from delta.tables import *

table_name = "dbo.sales_silver"

DeltaTable.createIfNotExists(spark) \
.tableName("sales_silver") \
.addColumn("SalesOrderNumber", StringType()) \
.addColumn("SalesOrderLineNumber", IntegerType()) \
.addColumn("OrderDate", DateType()) \
.addColumn("CustomerName", StringType()) \
.addColumn("Email", StringType()) \
.addColumn("Item", StringType()) \
.addColumn("Quantity", IntegerType()) \
.addColumn("UnitPrice", FloatType()) \
.addColumn("Tax", FloatType()) \
.addColumn("FileName", StringType()) \
.addColumn("IsFlagged", BooleanType()) \
.addColumn("CreatedTS", DateType()) \
.addColumn("ModifiedTS", DateType()) \
.execute()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## opération d'insertion/mise à jour
# 
# `deltaTable = DeltaTable.forPath(spark, 'Tables/sales_silver')`
# 
# 🎯 Objectif:
# 
# Charger une table Delta existante à partir de son chemin physique dans le Lakehouse.
# 
# Dans Fabric, une table Delta est stockée dans :

# MARKDOWN ********************

# ## 

# CELL ********************

from delta.tables import *

deltaTable = DeltaTable.forPath(spark, 'Tables/sales_silver')
print(deltaTable)

dfUpdates = df
display(dfUpdates)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

deltaTable.alias("silver") \
.merge(
    dfUpdates.alias('updates'),
    'silver.SalesOrderNumber = updates.SalesOrderNumber and silver.OrderDate = updates.OrderDate and silver.CustomerName = updates.CustomerName and silver.Item = updates.Item'

) \
.whenMatchedUpdate( set =
{

}
) \
.whenNotMatchedInsert( values = 
    {
      "SalesOrderNumber": "updates.SalesOrderNumber",
      "SalesOrderLineNumber": "updates.SalesOrderLineNumber",
      "OrderDate": "updates.OrderDate",
      "CustomerName": "updates.CustomerName",
      "Email": "updates.Email",
      "Item": "updates.Item",
      "Quantity": "updates.Quantity",
      "UnitPrice": "updates.UnitPrice",
      "Tax": "updates.Tax",
      "FileName": "updates.FileName",
      "IsFlagged": "updates.IsFlagged",
      "CreatedTS": "updates.CreatedTS",
      "ModifiedTS": "updates.ModifiedTS"
    }
)\
.execute()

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
