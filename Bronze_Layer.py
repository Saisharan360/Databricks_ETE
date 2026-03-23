# Databricks notebook source
df = spark.read.format("parquet").load("abfss://source@saidatabricksete.dfs.core.windows.net/orders")
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### **Dynamic capabilities**

# COMMAND ----------

dbutils.widgets.text("file_name","")

# COMMAND ----------

p_file_name = dbutils.widgets.get("file_name")

# COMMAND ----------

# MAGIC %md
# MAGIC ### **Data Reading**

# COMMAND ----------

df = spark.readStream.format("cloudFiles")\
            .option("cloudFiles.format","parquet")\
            .option("cloudFiles.schemaLocation",f"abfss://bronze@saidatabricksete.dfs.core.windows.net/Checkpoint_{p_file_name}")\
            .load(f"abfss://source@saidatabricksete.dfs.core.windows.net/{p_file_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### **Data Writing**

# COMMAND ----------

df.writeStream.format("parquet")\
            .outputMode("append")\
            .option("checkpointLocation",f"abfss://bronze@saidatabricksete.dfs.core.windows.net/Checkpoint_{p_file_name}")\
            .option("path",f"abfss://bronze@saidatabricksete.dfs.core.windows.net/{p_file_name}")\
            .trigger(once=True)\
            .start()

# COMMAND ----------

df = spark.read.format("parquet").load(f"abfss://bronze@saidatabricksete.dfs.core.windows.net/{p_file_name}")
df.display()

# COMMAND ----------

