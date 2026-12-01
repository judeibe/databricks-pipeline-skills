-- Loads yesterday's orders from staging into the sales table.
INSERT INTO prod_catalog.sales.orders
SELECT * FROM prod_catalog.staging.orders_daily;
