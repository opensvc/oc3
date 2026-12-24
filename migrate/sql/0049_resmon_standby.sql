-- 2026-12-24: om3 from 3.0.4 says "standby" of an instance with nothing up but
-- its standby resources, and of a resource in a passive role, as a secondary
-- drbd. It no longer says "stdby up" and "stdby down", which om2 and the former
-- om3 do. The enum of each status column refused the word, or stored '' in its
-- place. Added last in the enum: MariaDB then changes no row, whatever the size
-- of the table. The columns of type varchar(10) hold it already.
ALTER TABLE resmon
  MODIFY res_status enum('up','down','warn','n/a','undef','stdby up','stdby down','standby') DEFAULT 'undef';
