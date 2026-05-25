
DROP TABLE IF EXISTS main.default.poc3_orders_src;
DROP TABLE IF EXISTS main.default.poc3_payments_src;

CREATE TABLE main.default.poc3_orders_src (
  order_id INT,
  order_date DATE,
  customer_id STRING,
  order_amount DOUBLE,
  ts TIMESTAMP
)
USING DELTA
TBLPROPERTIES (
  delta.enableChangeDataFeed = true
);

CREATE TABLE main.default.poc3_payments_src (
  order_id INT,
  payment_date DATE,
  payment_status STRING,
  ts TIMESTAMP
)
USING DELTA
TBLPROPERTIES (
  delta.enableChangeDataFeed = true
);

-- --------------------------------------------------
-- Backfill load
-- --------------------------------------------------

INSERT INTO main.default.poc3_orders_src
  (order_id, order_date, customer_id, order_amount, ts)
VALUES
  (101, DATE '2026-05-08', 'C001', 120.00, TIMESTAMP '2026-05-08 09:00:00'),
  (102, DATE '2026-05-08', 'C002',  75.50, TIMESTAMP '2026-05-08 09:05:00'),
  (103, DATE '2026-05-08', 'C003', 200.00, TIMESTAMP '2026-05-08 09:10:00'),
  (104, DATE '2026-05-09', 'C001',  45.00, TIMESTAMP '2026-05-09 09:00:00'),
  (105, DATE '2026-05-09', 'C004', 300.00, TIMESTAMP '2026-05-09 09:05:00'),
  (106, DATE '2026-05-10', 'C005',  60.00, TIMESTAMP '2026-05-10 09:00:00');

INSERT INTO main.default.poc3_payments_src
  (order_id, payment_date, payment_status, ts)
VALUES
  (101, DATE '2026-05-08', 'DECLINED',   TIMESTAMP '2026-05-08 10:10:00'),
  (102, DATE '2026-05-08', 'AUTHORIZED', TIMESTAMP '2026-05-08 10:15:00'),
  (104, DATE '2026-05-09', 'AUTHORIZED', TIMESTAMP '2026-05-09 10:00:00');


-- --------------------------------------------------
-- Incremental load 1
-- --------------------------------------------------

INSERT INTO main.default.poc3_orders_src
  (order_id, order_date, customer_id, order_amount, ts)
VALUES
  (107, DATE '2026-05-11', 'C006',  90.00, TIMESTAMP '2026-05-11 09:00:00'),
  (108, DATE '2026-05-11', 'C002', 150.00, TIMESTAMP '2026-05-11 09:05:00');

INSERT INTO main.default.poc3_payments_src
  (order_id, payment_date, payment_status, ts)
VALUES
  (103, DATE '2026-05-08', 'AUTHORIZED', TIMESTAMP '2026-05-10 11:00:00'),
  (105, DATE '2026-05-09', 'CAPTURED',   TIMESTAMP '2026-05-10 11:10:00'),
  (106, DATE '2026-05-10', 'AUTHORIZED', TIMESTAMP '2026-05-10 11:30:00'),
  (107, DATE '2026-05-11', 'AUTHORIZED', TIMESTAMP '2026-05-11 10:00:00');

-- --------------------------------------------------
-- Incremental load 2
-- --------------------------------------------------

INSERT INTO main.default.poc3_orders_src
  (order_id, order_date, customer_id, order_amount, ts)
VALUES
  (109, DATE '2026-05-12', 'C003', 180.00, TIMESTAMP '2026-05-12 09:00:00'),
  (110, DATE '2026-05-12', 'C007', 220.00, TIMESTAMP '2026-05-12 09:10:00');

INSERT INTO main.default.poc3_payments_src
  (order_id, payment_date, payment_status, ts)
VALUES
  (108, DATE '2026-05-11', 'AUTHORIZED', TIMESTAMP '2026-05-12 08:00:00'),
  (109, DATE '2026-05-12', 'AUTHORIZED', TIMESTAMP '2026-05-12 10:00:00'),
  (110, DATE '2026-05-12', 'DECLINED',   TIMESTAMP '2026-05-12 10:05:00'),
  (111, DATE '2026-05-12', 'AUTHORIZED', TIMESTAMP '2026-05-12 10:10:00');

-- --------------------------------------------------
-- Incremental load 3
-- --------------------------------------------------

INSERT INTO main.default.poc3_orders_src
  (order_id, order_date, customer_id, order_amount, ts)
VALUES
  (111, DATE '2026-05-12', 'C009', 310.00, TIMESTAMP '2026-05-12 11:00:00');

-- No payment inserts for incremental load 3
