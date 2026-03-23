# Databricks notebook source
df = spark.read.table("databrick_catalog.bronze.regions")

# COMMAND ----------

df.display()

# COMMAND ----------

df = df.drop ("_rescued_data")

# COMMAND ----------

df.write.format("delta")\
        .mode("overwrite")\
        .save("abfss://silver@saidatabricksete.dfs.core.windows.net/regions")

# COMMAND ----------

df = spark.read.format("delta")\
          .load("abfss://silver@saidatabricksete.dfs.core.windows.net/regions")
df.display()

# COMMAND ----------

df = spark.read.format("delta")\
          .load("abfss://silver@saidatabricksete.dfs.core.windows.net/regions")
df.display()

# COMMAND ----------

df = spark.read.format("delta")\
          .load("abfss://silver@saidatabricksete.dfs.core.windows.net/products")
df.display()

# COMMAND ----------

