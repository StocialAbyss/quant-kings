-- Actual Hive on Tez; run-scoped external ORC tables.
SET hive.execution.engine=tez;
CREATE DATABASE IF NOT EXISTS ${hivevar:database};
USE ${hivevar:database};
CREATE EXTERNAL TABLE streaming_records (line STRING)
STORED AS TEXTFILE LOCATION '${hivevar:run_root}/streaming';

CREATE EXTERNAL TABLE event_daily (
 archive_date DATE, available_date DATE, events BIGINT, tone_sum DOUBLE,
 goldstein_sum DOUBLE, conflict_events BIGINT, mentions BIGINT, sources BIGINT,
 articles BIGINT, backfills BIGINT, category_partials BIGINT
) STORED AS ORC LOCATION '${hivevar:run_root}/hive/event_daily';
INSERT OVERWRITE TABLE event_daily
SELECT to_date(from_unixtime(unix_timestamp(get_json_object(line,'$.archive_date'),'yyyyMMdd'))),
 date_add(to_date(from_unixtime(unix_timestamp(get_json_object(line,'$.archive_date'),'yyyyMMdd'))),2),
 cast(get_json_object(line,'$.events') as bigint),cast(get_json_object(line,'$.tone_sum') as double),
 cast(get_json_object(line,'$.goldstein_sum') as double),cast(get_json_object(line,'$.conflict_events') as bigint),
 cast(get_json_object(line,'$.mentions') as bigint),cast(get_json_object(line,'$.sources') as bigint),
 cast(get_json_object(line,'$.articles') as bigint),cast(get_json_object(line,'$.backfills') as bigint),
 cast(get_json_object(line,'$.category_partials') as bigint)
FROM streaming_records WHERE get_json_object(line,'$.record_type')='daily';

CREATE EXTERNAL TABLE event_rejected (
 archive STRING,line_number BIGINT,reasons STRING,raw_base64 STRING,raw_sha256 STRING
) STORED AS ORC LOCATION '${hivevar:run_root}/hive/event_rejected';
INSERT OVERWRITE TABLE event_rejected SELECT get_json_object(line,'$.archive'),
 cast(get_json_object(line,'$.line_number') as bigint),get_json_object(line,'$.reasons'),
 get_json_object(line,'$.raw_base64'),get_json_object(line,'$.raw_sha256')
FROM streaming_records WHERE get_json_object(line,'$.record_type')='rejected';

CREATE EXTERNAL TABLE archive_audit (archive STRING,raw_rows BIGINT,accepted_rows BIGINT,rejected_rows BIGINT)
STORED AS ORC LOCATION '${hivevar:run_root}/hive/archive_audit';
INSERT OVERWRITE TABLE archive_audit SELECT get_json_object(line,'$.archive'),
 cast(get_json_object(line,'$.raw_rows') as bigint),cast(get_json_object(line,'$.accepted_rows') as bigint),
 cast(get_json_object(line,'$.rejected_rows') as bigint)
FROM streaming_records WHERE get_json_object(line,'$.record_type')='audit';

CREATE EXTERNAL TABLE event_features (
 available_date DATE,tone_7 DOUBLE,event_intensity DOUBLE,conflict_share_7 DOUBLE,
 recent_days BIGINT,reference_days BIGINT,first_archive_date DATE,last_archive_date DATE
) STORED AS ORC LOCATION '${hivevar:run_root}/hive/event_features';
INSERT OVERWRITE TABLE event_features
SELECT available_date,tone_recent/events_recent,
 ln((events_recent/7.0)/(events_reference/28.0)),conflict_recent/events_recent,
 recent_days,reference_days,first_archive_date,archive_date
FROM (
 SELECT archive_date,available_date,
 sum(tone_sum) OVER (ORDER BY archive_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) tone_recent,
 sum(events) OVER (ORDER BY archive_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) events_recent,
 sum(conflict_events) OVER (ORDER BY archive_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) conflict_recent,
 sum(events) OVER (ORDER BY archive_date ROWS BETWEEN 34 PRECEDING AND 7 PRECEDING) events_reference,
 count(*) OVER (ORDER BY archive_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) recent_days,
 count(*) OVER (ORDER BY archive_date ROWS BETWEEN 34 PRECEDING AND 7 PRECEDING) reference_days,
 min(archive_date) OVER (ORDER BY archive_date ROWS BETWEEN 34 PRECEDING AND CURRENT ROW) first_archive_date
 FROM event_daily
) windows
WHERE recent_days=7 AND reference_days=28 AND datediff(archive_date,first_archive_date)=34
 AND events_recent>0 AND events_reference>0;

SELECT 'ARCHIVE_RECONCILIATION',count(*),sum(raw_rows),sum(accepted_rows),sum(rejected_rows) FROM archive_audit;
SELECT 'DAILY_ROWS',count(*),sum(events),min(archive_date),max(archive_date) FROM event_daily;
SELECT 'REJECTED_ROWS',count(*) FROM event_rejected;
SELECT 'FEATURE_ROWS',count(*),min(available_date),max(available_date) FROM event_features;
