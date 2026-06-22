-- ============================================================
-- Flink MySQL CDC 专用账号
-- 所需权限：SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT
-- ============================================================
CREATE USER IF NOT EXISTS 'flinkcdc'@'%' IDENTIFIED BY 'flinkcdc123';

GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT
  ON *.* TO 'flinkcdc'@'%';

FLUSH PRIVILEGES;
