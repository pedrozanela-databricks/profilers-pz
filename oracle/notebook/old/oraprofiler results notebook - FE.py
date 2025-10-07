# Databricks notebook source
# MAGIC %md-sandbox
# MAGIC
# MAGIC <img style="float:left; padding-right: 20px;" src="/files/Users/laurent.leturgez@databricks.com/oraprofiler_pics/nb_results_pic1.png" width="40%">
# MAGIC This notebook is the first level of analysis. It will process data loaded from a preceding step into the delta database for this Oracle profiler (See. the blue square on the picture)
# MAGIC
# MAGIC It delivers informations and charts regarding:
# MAGIC
# MAGIC * **Configuration**:</br> 
# MAGIC In this section, we'll find Global Database configuration:<br>
# MAGIC   * instance count
# MAGIC   * containers and pluggable database
# MAGIC   * number of CPU
# MAGIC   * storage
# MAGIC
# MAGIC * **Performance and sizing**:</br> 
# MAGIC In this section, we'll find some information regarding the sizing (how many CPUs are consumed, concurrency/Session count, CPU and Wait classes across time).
# MAGIC
# MAGIC There won't be any drill down at container/pluggable level neither at schema level.
# MAGIC This will be addressed in a second step

# COMMAND ----------

# MAGIC %md
# MAGIC ### Meta information

# COMMAND ----------

dbutils.widgets.removeAll()

# COMMAND ----------

dbutils.widgets.text(name="CATALOG", label=" Catalog name", defaultValue="hive_metastore")
dbutils.widgets.text(name="DB", label=" Database name", defaultValue="oraprofiler")

# COMMAND ----------

# DBTITLE 1,Customer and extraction dates from the Oracle profiler dictionary
catalog = dbutils.widgets.get("CATALOG")
db = dbutils.widgets.get("DB")

meta = spark.sql(
    f"select distinct cust_name,date_format(extr_date,'yyyy-MM-dd') extr_date from {catalog}.{db}.config_instance"
)
cust_list = [data[0] for data in meta.collect()]
extr_date_list = [data[1] for data in meta.collect()]
dbutils.widgets.dropdown(
    name="CUSTOMER", label="Customer Name", defaultValue=cust_list[0], choices=cust_list
)
dbutils.widgets.dropdown(
    name="EXTRACT DATE",
    label="Extraction Date",
    defaultValue=extr_date_list[0],
    choices=extr_date_list,
)

# COMMAND ----------

# MAGIC %md
# MAGIC # Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC ## Instance(s), database and containers/pluggable layout

# COMMAND ----------

# DBTITLE 1,Instance configuration
q = f"""select INST_ID as `INSTANCE ID`,
       INSTANCE_NAME as `INSTANCE NAME`,
       VERSION,
       DATABASE_TYPE as `DATABASE TYPE`
from {catalog}.{db}.config_instance
where 1=1
and CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
"""
data = spark.sql(q)
display(data)

# COMMAND ----------

# DBTITLE 1,Database configuration
q = f"""select SCOPE,NAME, VALUE 
from {catalog}.{db}.config_db_features
where 1=1 
and CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
"""
data = spark.sql(q)
display(data)

# COMMAND ----------

# DBTITLE 1,Containers / Pluggable databases
q = f"""select INST_IDS as INSTANCES,
			 NAME as `CONTAINER NAME`,
			 OPEN_MODE as `OPEN MODE`,
			 PDB_COUNT as `PDB COUNT`
from {catalog}.{db}.config_containers
where 1=1
and CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
"""
data = spark.sql(q)
display(data)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Storage

# COMMAND ----------

# DBTITLE 1,Storage
q = f"""select CON_NAME, TABLESPACE_TYPE, GB, FREEGB, MAXGB
from {catalog}.{db}.config_storage
where 1=1
and CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
"""
data = spark.sql(q)
display(data)

# COMMAND ----------

# MAGIC %md
# MAGIC # Performance and sizing

# COMMAND ----------

# DBTITLE 1,Memory evolution
q = f"""
  select
    con_name,
    instance_number,
    snap_time,
    parameter_name,
    value/1024/1024 as valueMB
  from
    {catalog}.{db}.config_memory_evolution
  where
    CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
    and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
  order by snap_time
"""
data = spark.sql(q)
display(data)

# COMMAND ----------

# DBTITLE 1,Global Database load and cpu consumption
q = f"""
with cpu as (
  select
    scope,
    inst_id,
    stat_name,
    name,
    CUST_NAME,
    EXTR_DATE,
    value
  from
    {catalog}.{db}.config_db_features
  where
    scope = "INSTANCE"
    and stat_name = "NUM_CPUS"
    and CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
    and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
)
select
  date_format(perf_hm.mtime, 'yyyy/MM/dd') mtime,
  date_format(perf_hm.mtime, 'yyyy/MM/dd')||'-'||lpad(perf_hm.d,2,0) ||':00' as h,
  perf_hm.pdb_name,
  perf_hm.d as hour,
  sum(perf_hm.value) as value,
  2 as max,
  sum(perf_hm.core_nb) cpu,
  sum(perf_hm.value) * sum(perf_hm.core_nb) as cpu_consumed
from
  {catalog}.{db}.perf_hm as perf_hm,
  cpu
where
  1=1
  and perf_hm.mtime > date_sub(now(),30)
  and perf_hm.INSTANCE_NUMBER = cpu.inst_id
  and perf_hm.CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
  and perf_hm.EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
group by perf_hm.mtime,pdb_name,perf_hm.d
order by 1 desc,2,3;
"""
data = spark.sql(q)
display(data)

# COMMAND ----------

# DBTITLE 1,Global Database load Heatmap
q = f"""
select MTIME,
       NVL(00_01,0) as 00_01,NVL(00_01,0) AS 00_01,NVL(01_02,0) AS 01_02,NVL(02_03,0) AS 02_03,NVL(03_04,0) AS 03_04,NVL(04_05,0) AS 04_05,
       NVL(05_06,0) AS 05_06,NVL(06_07,0) AS 06_07,NVL(07_08,0) AS 07_08,NVL(08_09,0) AS 08_09,NVL(09_10,0) AS 09_10,NVL(10_11,0) AS 10_11,
       NVL(11_12,0) AS 11_12,NVL(12_13,0) AS 12_13,NVL(13_14,0) AS 13_14,NVL(14_15,0) AS 14_15,NVL(15_16,0) AS 15_16,NVL(16_17,0) AS 16_17,
       NVL(17_18,0) AS 17_18,NVL(18_19,0) AS 18_19,NVL(19_20,0) AS 19_20,NVL(20_21,0) AS 20_21,NVL(21_22,0) AS 21_22,NVL(22_22,0) AS 22_22,
       NVL(23_24,0) AS 23_24
       from (
select date_format(perf_hm.mtime, 'yyyy/MM/dd') as MTIME,D,sum(VALUE) as value
from {catalog}.{db}.perf_hm 
where CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
and perf_hm.mtime > date_sub(now(),30)
group by MTIME,D
order by mtime desc
)
pivot( cast(SUM(value) AS decimal(4,2))
       FOR d IN ('00' AS 00_01,'01' AS 01_02 ,'02' AS 02_03 ,'03' AS 03_04 ,'04' AS 04_05 ,'05' AS 05_06 ,
                 '06' AS 06_07 ,'07' AS 07_08 ,'08' AS 08_09 ,'09' AS 09_10 ,'10' AS 10_11 ,'11' AS 11_12 ,
                 '12' AS 12_13 ,'13' AS 13_14 ,'14' AS 14_15 ,'15' AS 15_16 ,'16' AS 16_17 ,'17' AS 17_18 ,
                 '18' AS 18_19 ,'19' AS 19_20 ,'20' AS 20_21 ,'21' AS 21_22 ,'22' AS 22_22 ,'23' AS 23_24 ) 
            )
"""

data = spark.sql(q).toPandas()

import plotly.graph_objects as go
import numpy as np

fig = go.Figure(
    data=go.Heatmap(
        z=np.delete(data.to_numpy(), 0, 1),
        x=data.columns[1:],
        y=(data.iloc[:, 0]).to_numpy(),
        visible=True,
        colorscale=[
            [0, "rgb(240,240,240)"],
            [0.125, "rgb(198,255,198)"],
            [0.25, "rgb(61,204,0)"],
            [0.375, "rgb(255,255,0)"],
            [0.5, "rgb(255, 216, 0)"],
            [1, "rgb(255, 0, 0)"],
        ],
        colorbar={"ticks": "outside"},
        xgap=1,
        ygap=1,
        zmin=0,
        zmax=2,
    )
)

fig.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## SQL Profiles (Workload types)

# COMMAND ----------

# DBTITLE 1,SQL profiles (Global Database)
q = f"""
select pdb_name, date_format(dt,"yyyy-MM-dd HH:00:00") as snapshot_date, command, PARSING_SCHEMA_NAME, sum(cnt) as CNT
from {catalog}.{db}.perf_sqltext
where 1=1
and CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
and dt > date_sub(now(),30)
group by 1,2,3,4
order by 1;
"""
data = spark.sql(q)
display(data)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Foreground sessions evolution (Concurrency)

# COMMAND ----------

# DBTITLE 1,Foreground Session evolution (Global Database scope)
q = f"""select name,INSTANCE_NUMBER,SNAP_TIME,sum(FOREGD_SESSION_CNT)
from {catalog}.{db}.perf_fgd_session_evol
where 
1=1
and CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
and SNAP_TIME > date_sub(now(),30)
group by 1,2,3
order by 1"""
data = spark.sql(q)
display(data)

# COMMAND ----------

# MAGIC %md
# MAGIC ## CPU And Wait classes (Performance profile)

# COMMAND ----------

# DBTITLE 1,CPU And Wait classes (Global Database Scope)
q = f"""
select mtime,pdb_name, WAIT_CLASS, INSTANCE_NUMBER||'-'||WAIT_CLASS as INST_WAIT_CLASS,sum(TOTAL_WAIT_TIME)
from {catalog}.{db}.perf_cpu_waits
where total_wait_time>0 and wait_class!='Idle'
and CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
and mtime > date_sub(now(),30)
group by 1,2,3,4
order by 1
"""
data = spark.sql(q)
display(data)
