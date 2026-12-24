-- 2026-12-24: the "standby" status of om3 from 3.0.4, see 0049_resmon_standby.sql.
-- mon_availstatus, mon_ipstatus and mon_fsstatus are varchar(10).
ALTER TABLE svcmon
  MODIFY mon_diskstatus enum('up','down','warn','n/a','undef','stdby up','stdby down','standby') DEFAULT 'undef',
  MODIFY mon_containerstatus enum('up','down','warn','n/a','undef','stdby up','stdby down','standby') DEFAULT 'undef',
  MODIFY mon_overallstatus enum('up','down','warn','n/a','undef','stdby up','stdby down','standby') DEFAULT 'undef',
  MODIFY mon_syncstatus enum('up','down','warn','n/a','undef','stdby up','stdby down','standby') DEFAULT 'undef',
  MODIFY mon_appstatus enum('up','down','warn','n/a','undef','stdby up','stdby down','standby') DEFAULT 'undef',
  MODIFY mon_hbstatus enum('up','down','warn','n/a','undef','stdby up','stdby down','standby') DEFAULT 'undef',
  MODIFY mon_sharestatus enum('up','down','warn','n/a','undef','stdby up','stdby down','standby') DEFAULT 'undef';
