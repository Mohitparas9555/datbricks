# Databricks notebook source

from pyspark.sql import SparkSession
from pyspark.sql.types import *

# Initialize Spark session
spark = SparkSession.builder.appName("SampleDataFrame").getOrCreate()

# Define schemas as provided
job_relation_schema = StructType([
    StructField("company", StringType(), True),
    StructField("territoryCode", StringType(), True),
    StructField("department", StringType(), True),
    StructField("position", StringType(), True),
    StructField("manager", StringType(), True),
    StructField("startDate", StringType(), True),
    StructField("endDate", StringType(), True)
])

job_information_schema = StructType([
    StructField("company", StringType(), True),
    StructField("territoryCode", StringType(), True),
    StructField("department", StringType(), True),
    StructField("position", StringType(), True),
    StructField("manager", StringType(), True),
    StructField("startDate", StringType(), True),
    StructField("endDate", StringType(), True),
    StructField("custom01", StringType(), True),
    StructField("custom02", StringType(), True),
    StructField("custom03", StringType(), True),
    StructField("custom04", StringType(), True),
    StructField("custom05", StringType(), True),
    StructField("custom06", StringType(), True),
    StructField("custom07", StringType(), True),
    StructField("custom08", StringType(), True),
    StructField("custom09", StringType(), True),
    StructField("custom10", StringType(), True),
    StructField("custom11", StringType(), True),
    StructField("custom12", StringType(), True),
    StructField("custom13", StringType(), True),
    StructField("custom14", StringType(), True),
    StructField("custom15", StringType(), True),
    StructField("location", StringType(), True),
    StructField("employee_class", StringType(), True),
    StructField("job_relation", ArrayType(job_relation_schema), True),
    StructField("start_date", StringType(), True),
    StructField("end_date", StringType(), True)
])

employment_information_schema = StructType([
    StructField("start_date", StringType(), True),
    StructField("end_date", StringType(), True),
    StructField("job_relation", ArrayType(job_relation_schema), True),
    StructField("job_information", ArrayType(job_information_schema), True),
    StructField("assignment_class", StringType(), True),
    StructField("planned_end_date", StringType(), True),
    StructField("actual_start_date", StringType(), True),
    StructField("last_date_worked", StringType(), True),
    StructField("assignment_type", StringType(), True),
    StructField("isactive", BooleanType(), True)
])

personal_information_schema = StructType([
    StructField("first_name", StringType(), True),
    StructField("last_name", StringType(), True),
    StructField("preferred_name", StringType(), True),
    StructField("middle_name", StringType(), True),
    StructField("prefix", StringType(), True),
    StructField("suffix", StringType(), True),
    StructField("start_date", StringType(), True),
    StructField("end_date", StringType(), True),
    StructField("job_information", ArrayType(job_information_schema), True)
])

email_information_schema = StructType([
    StructField("email_address", StringType(), True),
    StructField("email_type", StringType(), True),
    StructField("start_date", StringType(), True),
    StructField("end_date", StringType(), True)
])

phone_information_schema = StructType([
    StructField("phone_number", StringType(), True),
    StructField("phone_type", StringType(), True),
    StructField("start_date", StringType(), True),
    StructField("end_date", StringType(), True)
])

person_schema = StructType([
    StructField("person_id_external", StringType(), True),
    StructField("email_information", ArrayType(email_information_schema), True),
    StructField("phone_information", ArrayType(phone_information_schema), True),
    StructField("personal_information", ArrayType(personal_information_schema), True),
    StructField("employment_information", ArrayType(employment_information_schema), True)
])

root_schema = StructType([
    StructField("person", ArrayType(person_schema), True)
])

# Generate sample data
sample_data = {
    "person": [
        {
            "person_id_external": f"ID{i}",
            "email_information": [
                {"email_address": f"user{i}@example.com", "email_type": "work", "start_date": "2020-01-01", "end_date": "2023-01-01"}
            ],
            "phone_information": [
                {"phone_number": f"123456789{i}", "phone_type": "mobile", "start_date": "2020-01-01", "end_date": "2023-01-01"}
            ],
            "personal_information": [
                {
                    "first_name": f"First{i}",
                    "last_name": f"Last{i}",
                    "preferred_name": f"Pref{i}",
                    "middle_name": f"Middle{i}",
                    "prefix": "Mr.",
                    "suffix": "Jr.",
                    "start_date": "2020-01-01",
                    "end_date": "2023-01-01",
                    "job_information": [
                        {
                            "company": "CompanyA",
                            "territoryCode": "TC1",
                            "department": "Dept1",
                            "position": "Engineer",
                            "manager": "ManagerA",
                            "startDate": "2020-01-01",
                            "endDate": "2023-01-01",
                            "custom01": "C01",
                            "custom02": "C02",
                            "custom03": "C03",
                            "custom04": "C04",
                            "custom05": "C05",
                            "custom06": "C06",
                            "custom07": "C07",
                            "custom08": "C08",
                            "custom09": "C09",
                            "custom10": "C10",
                            "custom11": "C11",
                            "custom12": "C12",
                            "custom13": "C13",
                            "custom14": "C14",
                            "custom15": "C15",
                            "location": "LocationA",
                            "employee_class": "ClassA",
                            "job_relation": [
                                {
                                    "company": "CompanyA",
                                    "territoryCode": "TC1",
                                    "department": "Dept1",
                                    "position": "Engineer",
                                    "manager": "ManagerA",
                                    "startDate": "2020-01-01",
                                    "endDate": "2023-01-01"
                                }
                            ],
                            "start_date": "2020-01-01",
                            "end_date": "2023-01-01"
                        }
                    ]
                }
            ],
            "employment_information": [
                {
                    "start_date": "2020-01-01",
                    "end_date": "2023-01-01",
                    "job_relation": [
                        {
                            "company": "CompanyA",
                            "territoryCode": "TC1",
                            "department": "Dept1",
                            "position": "Engineer",
                            "manager": "ManagerA",
                            "startDate": "2020-01-01",
                            "endDate": "2023-01-01"
                        }
                    ],
                    "job_information": [
                        {
                            "company": "CompanyA",
                            "territoryCode": "TC1",
                            "department": "Dept1",
                            "position": "Engineer",
                            "manager": "ManagerA",
                            "startDate": "2020-01-01",
                            "endDate": "2023-01-01",
                            "custom01": "C01",
                            "custom02": "C02",
                            "custom03": "C03",
                            "custom04": "C04",
                            "custom05": "C05",
                            "custom06": "C06",
                            "custom07": "C07",
                            "custom08": "C08",
                            "custom09": "C09",
                            "custom10": "C10",
                            "custom11": "C11",
                            "custom12": "C12",
                            "custom13": "C13",
                            "custom14": "C14",
                            "custom15": "C15",
                            "location": "LocationA",
                            "employee_class": "ClassA",
                            "job_relation": [
                                {
                                    "company": "CompanyA",
                                    "territoryCode": "TC1",
                                    "department": "Dept1",
                                    "position": "Engineer",
                                    "manager": "ManagerA",
                                    "startDate": "2020-01-01",
                                    "endDate": "2023-01-01"
                                }
                            ],
                            "start_date": "2020-01-01",
                            "end_date": "2023-01-01"
                        }
                    ],
                    "assignment_class": "FullTime",
                    "planned_end_date": "2023-01-01",
                    "actual_start_date": "2020-01-01",
                    "last_date_worked": "2023-01-01",
                    "assignment_type": "Permanent",
                    "isactive": True
                }
            ]
        } for i in range(1, 16)
    ]
}

# Create DataFrame using the root schema
df = spark.createDataFrame([sample_data], schema=root_schema)



# COMMAND ----------

df.display()

# COMMAND ----------

display(dbutils.fs.ls("dbfs:/databricks-datasets/"))

# COMMAND ----------

# %python
# df.write.mode("overwrite").json("dbfs:/databricks-datasets/mohit/json_data")
# # df2 = spark.read.json("s3://your-bucket/path/json_data")
# # display(df2)
# # df2 = spark.read.json("dbfs:/tmp/mohit/json_data")
# # display(df2)


# COMMAND ----------

# # Write DataFrame as JSON to S3 (recommended for AWS)
# (
#   df
#   .coalesce(1)
#   .write
#   .mode("overwrite")
#   .json("s3://your-bucket/path/to/raw_people.json")
# )

# COMMAND ----------

