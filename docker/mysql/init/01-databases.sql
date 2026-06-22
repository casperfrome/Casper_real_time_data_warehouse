-- ============================================================
-- 业务库与样例表（对齐前端 mock：shop.orders / ucenter.users）
-- 容器首次启动时由 mysql 官方镜像自动执行
-- ============================================================

-- ---------- shop：订单库 ----------
CREATE DATABASE IF NOT EXISTS shop DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS shop.orders (
  order_id    BIGINT       NOT NULL AUTO_INCREMENT,
  user_id     INT          NOT NULL,
  amount      DECIMAL(10,2) NOT NULL DEFAULT 0,
  pay_status  VARCHAR(16)  NOT NULL DEFAULT 'CREATED',
  event_time  TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  PRIMARY KEY (order_id)
) ENGINE=InnoDB;

INSERT INTO shop.orders (user_id, amount, pay_status) VALUES
  (80421, 268.50, 'PAID'),
  (12044, 59.90,  'PAID'),
  (77310, 1280.00,'CREATED'),
  (45102, 34.00,  'PAID'),
  (90233, 799.00, 'PAID');

-- ---------- ucenter：用户中心库 ----------
CREATE DATABASE IF NOT EXISTS ucenter DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS ucenter.users (
  user_id    INT          NOT NULL,
  user_name  VARCHAR(64)  NOT NULL,
  city       VARCHAR(64)  NOT NULL DEFAULT '',
  updated_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (user_id)
) ENGINE=InnoDB;

INSERT INTO ucenter.users (user_id, user_name, city) VALUES
  (80421, 'Olivia Carter', 'Shanghai'),
  (12044, 'Liam Walsh',    'Beijing'),
  (77310, 'Noah Kim',      'Shenzhen'),
  (45102, 'Emma Davis',    'Chengdu'),
  (90233, 'Mason Lee',     'Hangzhou');
