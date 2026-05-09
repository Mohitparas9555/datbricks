# Databricks notebook source
# Databricks cell - mapping-sheet logic applied to input DataFrame `in0`
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql import DataFrame
from datetime import datetime
# Databricks: simple linear code (no def / functions)
from pyspark.sql import SparkSession

 

# COMMAND ----------

spark = SparkSession.builder.getOrCreate()
 
# -------------------------
# explicit schema (same as before)
# -------------------------
background_cert_schema = StructType([
    StructField("userid", StringType(), True),
    StructField("cert_name", StringType(), True),
    StructField("enddate", StringType(), True)
])
 
job_info_schema = StructType([
    StructField("position", StringType(), True),
    StructField("startDate", StringType(), True),
    StructField("endDate", StringType(), True),
    StructField("job_code", StringType(), True),
    StructField("custom", MapType(StringType(), StringType()), True)
])
 
employment_schema = StructType([
    StructField("start_date", StringType(), True),
    StructField("end_date", StringType(), True),
    StructField("isactive", BooleanType(), True),
    StructField("assignment_class", StringType(), True),
    StructField("job_information", ArrayType(job_info_schema), True)
])
 
personal_info_schema = StructType([
    StructField("first_name", StringType(), True),
    StructField("last_name", StringType(), True),
    StructField("middle_name", StringType(), True),
    StructField("job_information", ArrayType(job_info_schema), True)
])
 
email_info_schema = StructType([
    StructField("email_address", StringType(), True),
    StructField("email_type", StringType(), True),
    StructField("start_date", StringType(), True),
    StructField("end_date", StringType(), True)
])
 
phone_info_schema = StructType([
    StructField("phone_number", StringType(), True),
    StructField("phone_type", StringType(), True),
    StructField("start_date", StringType(), True),
    StructField("end_date", StringType(), True)
])
 
picklist_result_struct = StructType([
    StructField("results", StructType([
        StructField("optionid", StringType(), True),
        StructField("lable_en_gb", StringType(), True)
    ]), True)
])
 
picklist_schema = StructType([
    StructField("id", StringType(), True),
    StructField("values", ArrayType(picklist_result_struct), True)
])
 
person_schema = StructType([
    StructField("person_id_external", StringType(), True),
    StructField("personal_information", ArrayType(personal_info_schema), True),
    StructField("employment_information", ArrayType(employment_schema), True),
    StructField("email_information", ArrayType(email_info_schema), True),
    StructField("phone_information", ArrayType(phone_info_schema), True)
])
 
input_schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("username", StringType(), True),
    StructField("background_certificates", ArrayType(background_cert_schema), True),
    StructField("picklistv2", picklist_schema, True),
    StructField("person", ArrayType(person_schema), True)
])

# COMMAND ----------

# -------------------------
# sample data (5 rows)
# -------------------------
sample_data = [
    {
        "user_id": "U001",
        "username": "arya.k",
        "background_certificates": [
            {"userid":"U001","cert_name":"AWS-Cloud","enddate":"2024-08-10"},
            {"userid":"U001","cert_name":"Azure-Fund","enddate":"2023-05-01"}
        ],
        "picklistv2": {
            "id": "PL_A",
            "values": [
                {"results": {"optionid":"opt1","lable_en_gb":"Option One"}},
                {"results": {"optionid":"opt2","lable_en_gb":"Option Two"}}
            ]
        },
        "person": [
            {
                "person_id_external": "EMP001",
                "personal_information": [
                    {"first_name":"Arya","last_name":"Kumar","middle_name":"R","job_information":[]}
                ],
                "employment_information": [
                    {"start_date":"2020-01-01","end_date":"2025-12-31","isactive": True,
                     "assignment_class":"Regular",
                     "job_information":[ {"position":"Dev","startDate":"2020-01-01","endDate":"2025-12-31"} ]}
                ],
                "email_information":[ {"email_address":"arya.k@example.com","email_type":"work","start_date":"2020-01-01","end_date":None} ],
                "phone_information":[ {"phone_number":"900000001","phone_type":"mobile","start_date":"2020-01-01","end_date":None} ]
            }
        ]
    },
    {
        "user_id": "U002",
        "username": "priya.s",
        "background_certificates": [
            {"userid":"U002","cert_name":"HR-Foundations","enddate":"2022-11-15"}
        ],
        "picklistv2": {
            "id": "PL_B",
            "values": [
                {"results": {"optionid":"optA","lable_en_gb":"Alpha"}},
                {"results": {"optionid":"optB","lable_en_gb":"Beta"}},
                {"results": {"optionid":"optC","lable_en_gb":"Gamma"}}
            ]
        },
        "person": [
            {
                "person_id_external": "EMP002",
                "personal_information": [
                    {"first_name":"Priya","last_name":"Sharma","middle_name":None,"job_information":[]}
                ],
                "employment_information": [
                    {"start_date":"2019-06-01","end_date": None,"isactive": False,
                     "assignment_class":"Regular",
                     "job_information":[ {"position":"QA","startDate":"2019-06-01","endDate":None} ]}
                ],
                "email_information":[ {"email_address":"priya.s@example.com","email_type":"work","start_date":"2019-06-01","end_date":None} ],
                "phone_information":[ {"phone_number":"900000002","phone_type":"mobile","start_date":"2019-06-01","end_date":None} ]
            }
        ]
    },
    {
        "user_id": "U003",
        "username": "rahul.m",
        "background_certificates": [
            {"userid":"U003","cert_name":"GCP-Arch","enddate":"2025-02-28"},
            {"userid":"U003","cert_name":"Docker","enddate":"2020-10-10"}
        ],
        "picklistv2": {
            "id": "PL_C",
            "values": [
                {"results": {"optionid":"o1","lable_en_gb":"Red"}},
                {"results": {"optionid":"o2","lable_en_gb":"Green"}}
            ]
        },
        "person": [
            {
                "person_id_external": "EMP003",
                "personal_information": [
                    {"first_name":"Rahul","last_name":"Mehta","middle_name":"P","job_information":[]}
                ],
                "employment_information": [
                    {"start_date":"2021-03-15","end_date":"2023-12-31","isactive": False,
                     "assignment_class":"Contract",
                     "job_information":[ {"position":"Analyst","startDate":"2021-03-15","endDate":"2023-12-31"} ]}
                ],
                "email_information":[ {"email_address":"rahul.m@example.com","email_type":"work","start_date":"2021-03-15","end_date":None} ],
                "phone_information":[ {"phone_number":"900000003","phone_type":"mobile","start_date":"2021-03-15","end_date":None} ]
            }
        ]
    },
    {
        "user_id": "U004",
        "username": "neha.r",
        "background_certificates": [],
        "picklistv2": {
            "id": "PL_D",
            "values": [
                {"results": {"optionid":"z1","lable_en_gb":"Yes"}},
                {"results": {"optionid":"z2","lable_en_gb":"No"}}
            ]
        },
        "person": [
            {
                "person_id_external": "EMP004",
                "personal_information": [
                    {"first_name":"Neha","last_name":"Rao","middle_name":None,"job_information":[]}
                ],
                "employment_information": [
                    {"start_date":"2024-01-01","end_date":"2024-06-30","isactive": False,
                     "assignment_class":"Intern",
                     "job_information":[ {"position":"Intern","startDate":"2024-01-01","endDate":"2024-06-30"} ]}
                ],
                "email_information":[ {"email_address":"neha.r@example.com","email_type":"work","start_date":"2024-01-01","end_date":None} ],
                "phone_information":[ {"phone_number":"900000004","phone_type":"mobile","start_date":"2024-01-01","end_date":None} ]
            }
        ]
    },
    {
        "user_id": "U005",
        "username": "sahil.t",
        "background_certificates": [
            {"userid":"U005","cert_name":"Security+","enddate":"2023-09-30"}
        ],
        "picklistv2": {
            "id": "PL_E",
            "values": [
                {"results": {"optionid":"p1","lable_en_gb":"Small"}},
                {"results": {"optionid":"p2","lable_en_gb":"Medium"}},
                {"results": {"optionid":"p3","lable_en_gb":"Large"}}
            ]
        },
        "person": [
            {
                "person_id_external": "EMP005",
                "personal_information": [
                    {"first_name":"Sahil","last_name":"Tiwari","middle_name":"K","job_information":[]}
                ],
                "employment_information": [
                    {"start_date":"2018-05-01","end_date":"2022-05-01","isactive": False,
                     "assignment_class":"Regular",
                     "job_information":[ {"position":"Support","startDate":"2018-05-01","endDate":"2022-05-01"} ]},
                    {"start_date":"2023-01-01","end_date":"2026-01-01","isactive": True,
                     "assignment_class":"Regular",
                     "job_information":[ {"position":"Senior Support","startDate":"2023-01-01","endDate":"2026-01-01"} ]}
                ],
                "email_information":[ {"email_address":"sahil.t@example.com","email_type":"work","start_date":"2018-05-01","end_date":None} ],
                "phone_information":[ {"phone_number":"900000005","phone_type":"mobile","start_date":"2018-05-01","end_date":None} ]
            }
        ]
    }
]
 
in0 = spark.createDataFrame(sample_data, schema=input_schema)
in0.display()

# COMMAND ----------

# in0.write.mode("overwrite").json("/Volumes/hsbc/default/hsbc_vol/compound_emp.json")

# COMMAND ----------

from pyspark.sql import functions as F
 
df = in0 \
    .withColumn(
        "first_name",
        F.col("person")[0]["personal_information"][0]["first_name"]
    ) \
    .withColumn(
        "last_name",
        F.col("person")[0]["personal_information"][0]["last_name"]
    ) \
    .withColumn(
        "middle_name",
        F.col("person")[0]["personal_information"][0]["middle_name"]
    ) \
    .withColumn(
        "full_name",
        F.concat_ws(
            " ",
            F.col("person")[0]["personal_information"][0]["first_name"],
            F.col("person")[0]["personal_information"][0]["last_name"],
            F.col("person")[0]["personal_information"][0]["middle_name"]
        )
    )
df.display()

# COMMAND ----------

 
df = df.withColumn("background_cert_parsed",
                   F.expr("transform(background_certificates, x -> struct(x.userid as userid, x.cert_name as cert_name, to_date(x.enddate, 'yyyy-MM-dd') as enddate_dt))")
                  )
df.display()

# COMMAND ----------

df = df.withColumn("background_cert_latest",
                   F.expr("""
                     aggregate(
                       background_cert_parsed,
                       cast(null as struct<userid:string,cert_name:string,enddate_dt:date>),
                       (acc, x) -> case
                          when acc is null then x
                          when x.enddate_dt is null then acc
                          when acc.enddate_dt is null then x
                          when x.enddate_dt > acc.enddate_dt then x
                          else acc
                       end,
                       acc -> acc
                     )
                   """)
                  ).withColumn("background_cert_name", F.col("background_cert_latest.cert_name")) \
                   .withColumn("background_cert_enddate", F.col("background_cert_latest.enddate_dt"))
df.display()

# COMMAND ----------

df = df.withColumn("picklist_id", F.expr("picklistv2.id")) \
       .withColumn("picklist_labels_array", F.expr("transform(picklistv2.values, x -> x.results.lable_en_gb)")) \
       .withColumn("picklist_labels", F.when(F.expr("size(picklist_labels_array)=0"), F.lit(None))
                   .otherwise(F.expr("array_join(filter(picklist_labels_array, y -> y is not null), ', ')")))
df.display()

# COMMAND ----------


df = df.withColumn("employment_with_dates",
                   F.expr("""
                     transform(
                       person[0].employment_information,
                       e -> named_struct(
                         'start_date_dt', to_date(e.start_date, 'yyyy-MM-dd'),
                         'end_date_dt', to_date(e.end_date, 'yyyy-MM-dd'),
                         'isactive', e.isactive,
                         'job_information', e.job_information,
                         'raw', e
                       )
                     )
                   """)
                  )
df.display()

# COMMAND ----------

 
df = df.withColumn("employment_valid",
                   F.expr("""
                     transform(
                       employment_with_dates,
                       ev -> ( (ev.isactive = true) OR
                               (ev.start_date_dt is not null AND ev.start_date_dt <= current_date() AND
                                 (ev.end_date_dt is null OR ev.end_date_dt >= current_date()))
                             )
                     )
                   """)
                  )
df.display()

# COMMAND ----------

df = df.withColumn("first_valid_idx", F.expr("array_position(employment_valid, true)"))
df = df.withColumn("selected_employment", F.expr("CASE WHEN first_valid_idx > 0 THEN employment_with_dates[first_valid_idx - 1] ELSE null END"))
df.display()

# COMMAND ----------

df = df.withColumn("job_code", F.expr("CASE WHEN selected_employment is not null AND selected_employment.job_information is not null AND size(selected_employment.job_information) > 0 THEN selected_employment.job_information[0].position ELSE null END")) \
       .withColumn("employment_start", F.col("selected_employment.start_date_dt")) \
       .withColumn("employment_end", F.col("selected_employment.end_date_dt")) \
       .withColumn("is_active_employment", F.when(F.col("selected_employment.isactive") == True, F.lit(True)).otherwise(F.lit(False)))
df.display()

# COMMAND ----------

out0 = df.select(
    F.coalesce(F.expr("person[0].person_id_external"), F.col("user_id")).alias("user_id"),
    F.coalesce(F.expr("person[0].email_information[0].email_address"), F.col("username")).alias("username"),
    "first_name",
    "last_name",
    "middle_name",
    "full_name",
    "job_code",
    "employment_start",
    "employment_end",
    "is_active_employment",
    "background_cert_name",
    "background_cert_enddate",
    "picklist_id",
    "picklist_labels"
)
display(out0)
 