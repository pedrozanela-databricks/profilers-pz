col instance_number new_value instid noprint
select instance_number from gv$instance where inst_id=&1;

col nbcpu new_value cpucnt noprint 
SELECT value AS nbcpu FROM v$osstat WHERE stat_name='NUM_CPUS';

col spool_path new_value sub_spool_path noprint
select 'results/perf_hm_raw_'|| &instid ||'_'||&cpucnt||'.csv' as spool_path from dual;


set colsep ";"
set headsep on
set trimspool on
set underline off
set pages 50000 newpage NONE 
set long 99999
set linesize 5000
set feed off
set verify off

spool &sub_spool_path

WITH t AS(
    SELECT
        TO_CHAR(mtime, 'YYYY/MM/DD') mtime,
        instance_number,
        TO_CHAR(mtime, 'HH24') d,
        core_nb,
        LOAD AS value
    FROM
        (
            SELECT
                to_date(mtime, 'YYYY-MM-DD HH24') mtime,
                instance_number,
                core_nb,
                ROUND(SUM(c1), 2) AAS_WAIT,
                ROUND(SUM(c2), 2) AAS_CPU,
                ROUND(SUM(cnt), 2) AAS,
                ROUND(SUM(load), 2) LOAD
            FROM
                (
                    SELECT
                        ash.instance_number,
                        ash.con_id,
                        TO_CHAR(sample_time, 'YYYY-MM-DD HH24') mtime,
                        cpu.core_nb,
                        DECODE(session_state, 'WAITING', COUNT(*), 0) / 360 c1,
                        DECODE(session_state, 'ON CPU', COUNT(*), 0) / 360 c2,
                        COUNT(*) / 360 cnt,
                        COUNT(*) / 360 / cpu.core_nb load
                    FROM
                        cdb_hist_active_sess_history ash,
                        (
                            select
                                inst_id,
                                stat_name,
                                to_number(value) as core_nb
                            from
                                gv$osstat
                            where
                                stat_name = 'NUM_CPUS'
                                and inst_id = & 1
                        ) cpu
                    WHERE
                        1 = 1
                        and ash.instance_number = cpu.inst_id -- and sample_time >
                    GROUP BY
                        ash.instance_number,
                        ash.con_id,
                        cpu.core_nb,
                        TO_CHAR(sample_time, 'YYYY-MM-DD HH24'),
                        session_state,
                        cpu.core_nb
                ) q
            GROUP BY
                mtime,
                instance_number,
                core_nb
            order by
                1,
                2,
                3
        )
)
SELECT
    mtime,
    NVL("00-01_ ", 0) "00-01_ ",
    NVL("01-02_ ", 0) "01-02_ ",
    NVL("02-03_ ", 0) "02-03_ ",
    NVL("03-04_ ", 0) "03-04_ ",
    NVL("04-05_ ", 0) "04-05_ ",
    NVL("05-06_ ", 0) "05-06_ ",
    NVL("06-07_ ", 0) "06-07_ ",
    NVL("07-08_ ", 0) "07-08_ ",
    NVL("08-09_ ", 0) "08-09_ ",
    NVL("09-10_ ", 0) "09-10_ ",
    NVL("10-11_ ", 0) "10-11_ ",
    NVL("11-12_ ", 0) "11-12_ ",
    NVL("12-13_ ", 0) "12-13_ ",
    NVL("13-14_ ", 0) "13-14_ ",
    NVL("14-15_ ", 0) "14-15_ ",
    NVL("15-16_ ", 0) "15-16_ ",
    NVL("16-17_ ", 0) "16-17_ ",
    NVL("17-18_ ", 0) "17-18_ ",
    NVL("18-19_ ", 0) "18-19_ ",
    NVL("19-20_ ", 0) "19-20_ ",
    NVL("20-21_ ", 0) "20-21_ ",
    NVL("21-22_ ", 0) "21-22_ ",
    NVL("22-23_ ", 0) "22-23_ ",
    NVL("23-24_ ", 0) "23-24_ "
FROM
    t pivot( SUM(value) AS " " FOR d IN ('00' AS "00-01",'01' AS "01-02",'02' AS "02-03",'03' AS "03-04",'04' AS "04-05",'05' AS "05-06",'06' AS "06-07",'07' AS "07-08",
				       '08' AS "08-09",'09' AS "09-10",'10' AS "10-11", '11' AS "11-12",'12' AS "12-13",'13' AS "13-14",'14' AS "14-15",'15' AS "15-16",
				       '16' AS "16-17",'17' AS "17-18",'18' AS "18-19",'19' AS "19-20",'20' AS "20-21",'21' AS "21-22", '22' AS "22-23",'23' AS "23-24")
	 )
        ORDER BY
            mtime
/
spool off
