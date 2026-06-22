CREATE DATABASE IF NOT EXISTS dwh;

CREATE TABLE IF NOT EXISTS dwh.ads_gmv_realtime (
  city          VARCHAR(64),
  total_gmv     DECIMAL(20,2),
  total_orders  BIGINT
)
PRIMARY KEY (city)
DISTRIBUTED BY HASH(city) BUCKETS 4
PROPERTIES ("replication_num" = "1");

CREATE TABLE IF NOT EXISTS dwh.dws_user_trade_1d (
  user_id    INT,
  order_cnt  BIGINT,
  gmv        DECIMAL(20,2),
  last_time  DATETIME
)
PRIMARY KEY (user_id)
DISTRIBUTED BY HASH(user_id) BUCKETS 8
PROPERTIES ("replication_num" = "1");

CREATE TABLE IF NOT EXISTS dwh.dwd_order_enrich (
  order_id    BIGINT,
  user_id     INT,
  user_name   VARCHAR(64),
  city        VARCHAR(64),
  amount      DECIMAL(10,2),
  pay_status  VARCHAR(16),
  event_time  DATETIME
)
PRIMARY KEY (order_id)
DISTRIBUTED BY HASH(order_id) BUCKETS 8
PROPERTIES ("replication_num" = "1");

SHOW TABLES FROM dwh;
