# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC This code is designed to handle dynamic JSON schemas where:
# MAGIC
# MAGIC New columns can appear anytime (like phone_number)
# MAGIC
# MAGIC Existing columns with Struct or Array data types might get corrupted (type mismatch)
# MAGIC
# MAGIC Valid records should not be rejected just because new primitive columns are added

# COMMAND ----------

# MAGIC %md
# MAGIC mergeSchema = true allows Spark to automatically add new columns when writing data (schema evolution).

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import schema_of_json,from_json,col


# COMMAND ----------

# DBTITLE 1,Cell 3
spark = SparkSession.builder \
    .appName("DynamicSchemaMerge") \
    .config("spark.sql.parquet.mergeSchema", "true") \
    .getOrCreate()


# COMMAND ----------

# MAGIC %md
# MAGIC Record 1 → Valid structure
# MAGIC
# MAGIC Record 2 → New column phone_number (should be accepted)
# MAGIC
# MAGIC Record 3 → student_info expected as Struct but received String (corrupted)

# COMMAND ----------

raw_input = [
    ('{"name": "Rahul", "student_info": {"age": 20}, "subjects": ["Maths"]}'),
    ('{"name": "Priya", "student_info": {"age": 22}, "subjects": ["Bio"], "phone_number": "98765008"}'),
    ('{"name": "Amit", "student_info": "Incomplete", "subjects": ["Arts"]}')
]

df_raw = spark.createDataFrame(raw_input, "string").toDF("raw_json")


# COMMAND ----------

# MAGIC %md
# MAGIC Extracts schema dynamically from the first JSON record
# MAGIC
# MAGIC Avoids hardcoding schema
# MAGIC
# MAGIC Supports schema evolution

# COMMAND ----------

base_schema_json = df_raw.select(
    schema_of_json(df_raw.select("raw_json").first()[0])
).collect()[0][0]


# COMMAND ----------

# MAGIC %md
# MAGIC Parses JSON using detected schema
# MAGIC
# MAGIC If data type mismatches (Struct/Array), Spark converts it to NULL

# COMMAND ----------

df_parsed = df_raw.withColumn(
    "data", from_json(col("raw_json"), base_schema_json)
).select("raw_json", "data.*")


# COMMAND ----------

# MAGIC %md
# MAGIC Checks only complex data types (Struct / Array)
# MAGIC
# MAGIC If column is NULL but exists in raw JSON, then data is corrupted
# MAGIC
# MAGIC New primitive columns are not blocked

# COMMAND ----------

df_final = df_parsed.withColumn(
    "is_corrupted",
    (col("student_info").isNull() & col("raw_json").contains("student_info")) |
    (col("subjects").isNull() & col("raw_json").contains("subjects"))
)


# COMMAND ----------

df_final.display()

# COMMAND ----------

# MAGIC %md
# MAGIC Valid data → Goes to final table
# MAGIC
# MAGIC Corrupted data → Logged separately for analysis

# COMMAND ----------

valid_df = df_final.filter("is_corrupted == false")
print("Valid data")
valid_df.display()
corrupted_df = df_final.filter("is_corrupted == true")
print("INValid data")
corrupted_df.display()
