# Databricks notebook source
dbutils.widgets.removeAll()

# COMMAND ----------

from datetime import date
today=date.today()
dbutils.widgets.text(name="CATALOG", label="Catalog name", defaultValue="hive_metastore")
dbutils.widgets.text(name="DB", label="Database name", defaultValue="oraprofiler")
dbutils.widgets.text(name="SOURCE", label=" Source files prefix", defaultValue="s3://oetrta/lleturgez/oracle-profiler/results")
dbutils.widgets.text(name="CUSTOMER", label=" Customer name", defaultValue="PROOF")
dbutils.widgets.text(name="EXTRACT_DATE", label=" Extraction Date (yyyyMMdd)", defaultValue=today.strftime("%Y%m%d"))

# COMMAND ----------

# MAGIC %fs ls s3://oetrta/lleturgez/oracle-profiler/customers/Amadeus/hospitality/run2/results_R360PD/

# COMMAND ----------

# MAGIC %fs head s3://oetrta/lleturgez/oracle-profiler/customers/xylem/config_db_features.csv

# COMMAND ----------

from pyspark.sql.functions import lit, to_date

source=dbutils.widgets.get("SOURCE")
data_dict={
  "config_containers":"config_containers.csv",
  "config_db_features":"config_db_features.csv",
  "config_instance":"config_instance.csv",
  "config_memory_evolution":"config_memory_evolution.csv",
  "config_pdb_objects":"config_pdb_objects.csv",
  "config_pdb_partitions":"config_pdb_partitions.csv",
  "config_storage":"config_storage.csv",
  "perf_cpu_waits":"perf_cpu_waits.csv",
  "perf_fgd_session_evol":"perf_fgd_session_evol.csv",
  "perf_hm":"perf_hm.csv",
  "perf_sqltext":"perf_sqltext.csv"
}

cust=dbutils.widgets.get("CUSTOMER")
extrdate=dbutils.widgets.get("EXTRACT_DATE")
catalog=dbutils.widgets.get("CATALOG")
db=dbutils.widgets.get("DB")

df={}
for key in data_dict:
  print(f"key : {key} | value = {data_dict[key]}")
  df[key]=(spark.read.format("csv")
           .option("ignoreLeadingWhiteSpace",True)
           .option("ignoreTrailingWhiteSpace",True)
           .option("header",True)
           .option("inferSchema",True)
           .option("sep",";").load(f"{source}/{data_dict[key]}")
           .withColumn("CUST_NAME", lit(cust))
           .withColumn("EXTR_DATE",to_date(lit(extrdate),"yyyyMMdd"))
          )
  df[key].createOrReplaceTempView(key)

# COMMAND ----------

from pyspark.sql.functions import col, to_date, to_timestamp
from pyspark.sql.types import StringType,BooleanType,DateType

df["perf_hm"]=df["perf_hm"].withColumn("MTIME", to_date(col("MTIME"),'yyyy/MM/dd' ))
df["config_memory_evolution"]=df["config_memory_evolution"].withColumn("SNAP_TIME", to_timestamp(col("SNAP_TIME"), 'yyyy-MM-dd HH:mm:ss'))
df["config_memory_evolution"]=df["config_memory_evolution"].withColumn("VALUE",df["config_memory_evolution"].VALUE.cast('bigInt'))
df["config_containers"]=df["config_containers"].withColumn("INST_IDS",df["config_containers"].INST_IDS.cast('string'))

# COMMAND ----------

display(df["config_memory_evolution"])
#display(df["perf_fgd_session_evol"])
#display(df["sqlqueries"].withColumn("DT", to_timestamp(col("DT"))))

# COMMAND ----------

# DBTITLE 1,Database and empty table creation (must be executed once)
# spark.sql(f"use catalog {catalog}")
# spark.sql(f"drop database if exists {db} cascade")
# spark.sql(f"create database if not exists {db}")
# # The following code creates tables with only their structure and no data (Filter clause 1=2)
# for key in df:
#   print(f"Key = {key}")
#   # df[key].show()
#   tabname=f"{db}.{key}"
#   df[key].where("1=2").write.format("delta").saveAsTable(name=tabname, mode="ignore")

# COMMAND ----------

# DBTITLE 1,Load Data
spark.sql(f"use catalog {catalog}")

for key in df:
  df_test=spark.read.table(f"{db}.{key}").where(f"CUST_NAME='{cust}' AND EXTR_DATE=to_date('{extrdate}', 'yyyyMMdd')")
  
  if (df_test.count() == 0):
    # Inserting data because no data found for this customer at this extraction date in the database
    print(f"Key = {key}")
    df[key].show()
    tabname=f"{db}.{key}"
    df[key].write.format("delta").saveAsTable(name=tabname, mode="append")
    spark.sql(f"OPTIMIZE {db}.{key} ZORDER BY CUST_NAME, EXTR_DATE")
    spark.sql(f"ANALYZE TABLE {db}.{key} COMPUTE STATISTICS FOR ALL COLUMNS")
  else:
    print(">>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>")
    print(f"Exception for table {db}.{key}")
    print(f"Data already exist for customer: {cust} with extract date={extrdate}")
    print("<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<")
