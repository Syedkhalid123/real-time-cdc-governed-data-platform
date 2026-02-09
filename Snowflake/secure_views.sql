USE ROLE ACCOUNTADMIN;
USE DATABASE SMART_CITY_DB;
USE SCHEMA GOLD;

CREATE OR REPLACE SECURE VIEW V_FACT_ORDERS AS
SELECT
    order_id,
    customer_id,
    merchant_id,
    region,
    order_status,
    order_amount,
    event_type,
    last_updated_time,
    is_cancelled
FROM FACT_ORDERS;

-- Apply same RLS to view
ALTER VIEW V_FACT_ORDERS
  ADD ROW ACCESS POLICY REGION_RLS
  ON (region);
