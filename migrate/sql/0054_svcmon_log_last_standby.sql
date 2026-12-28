-- 2026-12-24: the "standby" status of om3 from 3.0.4, see 0049_resmon_standby.sql.
ALTER TABLE svcmon_log_last
  MODIFY mon_overallstatus enum('up','down','warn','n/a','undef','stdby up','stdby down','standby') DEFAULT 'undef',
  MODIFY mon_ipstatus enum('up','down','warn','n/a','undef','stdby up','stdby down','standby') DEFAULT 'undef',
  MODIFY mon_fsstatus enum('up','down','warn','n/a','undef','stdby up','stdby down','standby') DEFAULT 'undef',
  MODIFY mon_diskstatus enum('up','down','warn','n/a','undef','stdby up','stdby down','standby') DEFAULT 'undef',
  MODIFY mon_containerstatus enum('up','down','warn','n/a','undef','stdby up','stdby down','standby') DEFAULT 'undef',
  MODIFY mon_syncstatus enum('up','down','warn','n/a','undef','stdby up','stdby down','standby') DEFAULT 'undef',
  MODIFY mon_appstatus enum('up','down','warn','n/a','undef','stdby up','stdby down','standby') DEFAULT 'undef',
  MODIFY mon_hbstatus enum('up','down','warn','n/a','undef','stdby up','stdby down','standby') DEFAULT 'undef',
  MODIFY mon_availstatus enum('up','down','warn','n/a','undef','stdby up','stdby down','standby') DEFAULT 'undef',
  MODIFY mon_sharestatus enum('up','down','warn','n/a','undef','stdby up','stdby down','standby') DEFAULT 'undef';
