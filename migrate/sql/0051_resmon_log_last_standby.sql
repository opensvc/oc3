-- 2026-12-24: the "standby" status of om3 from 3.0.4, see 0049_resmon_standby.sql.
ALTER TABLE resmon_log_last
  MODIFY res_status enum('up','down','warn','n/a','undef','stdby up','stdby down','standby') DEFAULT 'undef';
