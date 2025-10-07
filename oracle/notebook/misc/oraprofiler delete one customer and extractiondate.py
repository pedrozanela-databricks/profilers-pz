# Databricks notebook source
dbutils.widgets.removeAll()

# COMMAND ----------

dbutils.widgets.text(name="CATALOG", label=" Catalog name", defaultValue="hive_metastore")
dbutils.widgets.text(name="DB", label=" Database name", defaultValue="oraprofiler")

# COMMAND ----------

catalog=dbutils.widgets.get("CATALOG")
db=dbutils.widgets.get("DB")

meta=spark.sql(f"select distinct cust_name,date_format(extr_date,'yyyy-MM-dd') extr_date from {catalog}.{db}.config_instance")
cust_list=[data[0] for data in meta.collect()]
extr_date_list=[data[1] for data in meta.collect()]
dbutils.widgets.dropdown(name='CUSTOMER',label='Customer Name',defaultValue=cust_list[0],choices=cust_list)
dbutils.widgets.dropdown(name='EXTRACT DATE',label='Extraction Date',defaultValue=extr_date_list[0],choices=extr_date_list)


# COMMAND ----------

from pyspark.sql.functions import concat_ws,col
spark.sql(f"use catalog {catalog}")
db_list=(spark.sql(f"show tables in {db}").select('database','tableName'))
db_concat=db_list.select(concat_ws('.',db_list.database,db_list.tableName).alias('fullName'))
table2drop=db_concat.rdd.map(lambda x:x.fullName).collect()

for i in table2drop:
  q=f"delete from {i} where cust_name='{dbutils.widgets.get('CUSTOMER')}' and extr_date='{dbutils.widgets.get('EXTRACT DATE')}'";
  print(f"Executing: {q}")
  spark.sql(q)
