# Databricks notebook source
# MAGIC %md
# MAGIC TODO (Laurent): Add documentation here and before each cell

# COMMAND ----------

# MAGIC %md
# MAGIC ### Meta information

# COMMAND ----------

dbutils.widgets.removeAll()

# COMMAND ----------

# DBTITLE 1,Customer and extraction dates from the Oracle profiler dictionary
meta=spark.sql("select distinct cust_name,date_format(extr_date,'yyyy-MM-dd') extr_date from hive_metastore.ora_profiler.config_instance")
cust_list=[data[0] for data in meta.collect()]
extr_date_list=[data[1] for data in meta.collect()]
dbutils.widgets.dropdown(name='CUSTOMER',label='Customer Name',defaultValue=cust_list[0],choices=cust_list)
dbutils.widgets.dropdown(name='EXTRACT DATE',label='Extraction Date',defaultValue=extr_date_list[0],choices=extr_date_list)

# COMMAND ----------

meta_pdb_sql=f"""select distinct NAME as `CONTAINER NAME`
from hive_metastore.ora_profiler.config_containers
where CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
and NAME not in ('PDB$SEED')"""
meta_pdb=spark.sql(meta_pdb_sql)
pdb_list=[data[0] for data in meta_pdb.collect()]

dbutils.widgets.dropdown(name='CONT_NAME',label='Container Name',defaultValue=pdb_list[0],choices=pdb_list)

# COMMAND ----------

# MAGIC %md
# MAGIC # Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC ## Instance(s), database and containers/pluggable layout

# COMMAND ----------

# DBTITLE 1,Instance configuration
q=f"""select INST_ID as `INSTANCE ID`,
       INSTANCE_NAME as `INSTANCE NAME`,
       VERSION,
       DATABASE_TYPE as `DATABASE TYPE`
from hive_metastore.ora_profiler.config_instance
where 1=1
and CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
"""
data=spark.sql(q)
display(data)

# COMMAND ----------

# DBTITLE 1,Database configuration
q=f"""select NAME, VALUE 
from hive_metastore.ora_profiler.config_db_features
where 1=1 
and CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
"""
data=spark.sql(q)
display(data)

# COMMAND ----------

# DBTITLE 1,Containers / Pluggable databases
q=f"""select INST_IDS as INSTANCES,
			 NAME as `CONTAINER NAME`,
			 OPEN_MODE as `OPEN MODE`,
			 PDB_COUNT as `PDB COUNT`
from hive_metastore.ora_profiler.config_containers
where 1=1
and CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
"""
data=spark.sql(q)
display(data)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Objects

# COMMAND ----------

# DBTITLE 1,Pluggable Database Objects by schema
q=f"""select pdb_name, owner as `schema owner`, object_type as `Object type`, cnt as `Count` 
from ora_profiler.config_pdb_objects
where 1=1
and pdb_name='{dbutils.widgets.get('CONT_NAME')}' 
and CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
--order by 1,2,3,4 desc;
"""
data=spark.sql(q)
display(data)


# COMMAND ----------

# DBTITLE 1,Pluggable Database partitioned objects by schema
q=f"""select PDB_NAME||'.'||OWNER as `PDB.OWNER`, 
       OBJECT_TYPE as `OBJECT TYPE`, 
       CNT as `COUNT`
from hive_metastore.ora_profiler.config_pdb_partitions
where 1=1
and pdb_name='{dbutils.widgets.get('CONT_NAME')}' 
and CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')"""
data=spark.sql(q)
display(data)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Storage

# COMMAND ----------

# DBTITLE 1,Storage
q=f"""select CON_NAME, TABLESPACE_TYPE, GB, FREEGB, MAXGB
from hive_metastore.ora_profiler.config_storage
where 1=1
and CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
"""
data=spark.sql(q)
display(data)

# COMMAND ----------

# MAGIC %md
# MAGIC # Performance and sizing

# COMMAND ----------

# DBTITLE 1,Database load and cpu consumption
q=f"""
with cpu as (
  select
    scope,
    inst_id,
    stat_name,
    name,
    value,
    CUST_NAME,
    EXTR_DATE
  from
    ora_profiler.config_db_features
  where
    scope = "INSTANCE"
    and stat_name = "NUM_CPUS"
)
select
  date_format(perf_hm.mtime, 'yyyy/MM/dd') mtime,
  date_format(perf_hm.mtime, 'yyyy/MM/dd')||'-'||perf_hm.d ||':00' as h,
  perf_hm.pdb_name,
  perf_hm.d as hour,
  perf_hm.value,
  --		   cpu.value as num_cpus,
  perf_hm.value * cpu.value as cpu_consumed
from
  ora_profiler.perf_hm as perf_hm,
  cpu
where
  perf_hm.PDB_NAME ='{dbutils.widgets.get('CONT_NAME')}'
  and perf_hm.INSTANCE_NUMBER = cpu.inst_id
  and perf_hm.CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
  and perf_hm.EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
order by 1 desc,2,3;
"""
data=spark.sql(q)
display(data)

# COMMAND ----------

# DBTITLE 1,Global Database load Heatmap
q=f"""
select MTIME,
       NVL(00_01,0) as 00_01,NVL(00_01,0) AS 00_01,NVL(01_02,0) AS 01_02,NVL(02_03,0) AS 02_03,NVL(03_04,0) AS 03_04,NVL(04_05,0) AS 04_05,
       NVL(05_06,0) AS 05_06,NVL(06_07,0) AS 06_07,NVL(07_08,0) AS 07_08,NVL(08_09,0) AS 08_09,NVL(09_10,0) AS 09_10,NVL(10_11,0) AS 10_11,
       NVL(11_12,0) AS 11_12,NVL(12_13,0) AS 12_13,NVL(13_14,0) AS 13_14,NVL(14_15,0) AS 14_15,NVL(15_16,0) AS 15_16,NVL(16_17,0) AS 16_17,
       NVL(17_18,0) AS 17_18,NVL(18_19,0) AS 18_19,NVL(19_20,0) AS 19_20,NVL(20_21,0) AS 20_21,NVL(21_22,0) AS 21_22,NVL(22_22,0) AS 22_22,
       NVL(23_24,0) AS 23_24
       from (
select MTIME,D,sum(VALUE) as value
from hive_metastore.ora_profiler.perf_hm 
where CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
group by MTIME,D
)
pivot( cast(SUM(value) AS decimal(4,2))
       FOR d IN ('00' AS 00_01,'01' AS 01_02 ,'02' AS 02_03 ,'03' AS 03_04 ,'04' AS 04_05 ,'05' AS 05_06 ,
                 '06' AS 06_07 ,'07' AS 07_08 ,'08' AS 08_09 ,'09' AS 09_10 ,'10' AS 10_11 ,'11' AS 11_12 ,
                 '12' AS 12_13 ,'13' AS 13_14 ,'14' AS 14_15 ,'15' AS 15_16 ,'16' AS 16_17 ,'17' AS 17_18 ,
                 '18' AS 18_19 ,'19' AS 19_20 ,'20' AS 20_21 ,'21' AS 21_22 ,'22' AS 22_22 ,'23' AS 23_24 ) 
            )
ORDER BY mtime"""

data=spark.sql(q).toPandas()

import plotly.graph_objects as go
import numpy as np

fig = go.Figure(data=go.Heatmap(z=np.delete(data.to_numpy(),0,1),
                                x=data.columns[1:],
                                y=(data.iloc[:,0]).to_numpy(),visible=True,
                                colorscale=[
                                                 [0, 'rgb(240,240,240)'],
                                                 [0.125, 'rgb(198,255,198)'],
                                                 [0.25, 'rgb(61,204,0)'],
                                                 [0.375, 'rgb(255,255,0)'],
                                                 [0.5, 'rgb(255, 216, 0)'],
                                                 [1, 'rgb(255, 0, 0)']
                                              ],
                                colorbar= {
                                      'ticks': 'outside'
                                  },
                                xgap = 1,
                                ygap = 1,
                                zmin = 0, 
                                zmax = 2
                               )
               )
fig.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## SQL Profiles (Workload types)

# COMMAND ----------

# DBTITLE 1,SQL profiles (For selected Container / PDB)
q=f"""
select pdb_name, date_format(dt,"yyyy-MM-dd HH:00:00") as snapshot_date, command, PARSING_SCHEMA_NAME, sum(cnt) as CNT
from ora_profiler.perf_sqltext
where 1=1
-- PARSING_SCHEMA_NAME IN ({{ SCHEMA_USER }})
and pdb_name='{dbutils.widgets.get('CONT_NAME')}' 
and CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
group by 1,2,3,4
order by 1;
"""
data=spark.sql(q)
display(data)

# COMMAND ----------

# DBTITLE 1,Schema List
q=f"""select distinct PARSING_SCHEMA_NAME as `Available schemas`
from hive_metastore.ora_profiler.perf_sqltext 
where 1=1
and pdb_name='{dbutils.widgets.get('CONT_NAME')}' 
and CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
"""
schema=spark.sql(q)
schema_list=[data[0] for data in schema.collect()]
display(schema)

# COMMAND ----------

# DBTITLE 1,SQL profiles drill down by Schema
# Put your schema name here (Case sensitive)
schema_name='SH'
q=f"""
select pdb_name, date_format(dt,"yyyy-MM-dd HH:00:00") as snapshot_date, command, PARSING_SCHEMA_NAME, sum(cnt) as CNT
from hive_metastore.ora_profiler.perf_sqltext
where 1=1
and pdb_name='{dbutils.widgets.get('CONT_NAME')}' 
and CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
and PARSING_SCHEMA_NAME='{schema_name}'
group by 1,2,3,4
order by 1;
"""
data=spark.sql(q)
display(data)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Foreground sessions evolution (Concurrency)

# COMMAND ----------

# DBTITLE 1,Foreground Session evolution (Global Database scope)
q=f"""select name,INSTANCE_NUMBER,SNAP_TIME,sum(FOREGD_SESSION_CNT)
from ora_profiler.perf_fgd_session_evol
where 
1=1
and CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
group by 1,2,3
order by 1"""
data=spark.sql(q)
display(data)

# COMMAND ----------

# DBTITLE 1,Foreground Session evolution (Selected Container/PDB scope)
q=f"""select name,INSTANCE_NUMBER,SNAP_TIME,sum(FOREGD_SESSION_CNT)
from ora_profiler.perf_fgd_session_evol
where 
1=1
-- and INSTANCE_NUMBER IN ({{INST ID}})
and name='{dbutils.widgets.get('CONT_NAME')}' 
and CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
group by 1,2,3
order by 1"""
data=spark.sql(q)
display(data)

# COMMAND ----------

# MAGIC %md
# MAGIC ## CPU And Wait classes (Performance profile)

# COMMAND ----------

# DBTITLE 1,CPU And Wait classes (Selected Container/PDB scope)
q=f"""
select mtime,pdb_name, WAIT_CLASS, INSTANCE_NUMBER||'-'||WAIT_CLASS as INST_WAIT_CLASS,sum(TOTAL_WAIT_TIME)
from ora_profiler.perf_cpu_waits
where total_wait_time>0 and wait_class!='Idle'
and PDB_NAME= '{dbutils.widgets.get('CONT_NAME')}' 
and CUST_NAME = '{dbutils.widgets.get('CUSTOMER')}'
and EXTR_DATE = to_date('{dbutils.widgets.get('EXTRACT DATE')}','yyyy-MM-dd')
group by 1,2,3,4
order by 1
"""
data=spark.sql(q)
display(data)
