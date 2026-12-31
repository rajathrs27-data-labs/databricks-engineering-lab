-- Replace these example names with the workspace's actual catalog and schema.

-- Total sales revenue and order count
SELECT
  SUM(total_amount) AS total_sales_revenue,
  COUNT(DISTINCT order_id) AS total_orders
FROM workspace.default.silver_sales;

-- Revenue by region
SELECT
  region,
  SUM(total_amount) AS total_revenue,
  COUNT(DISTINCT order_id) AS total_orders
FROM workspace.default.silver_sales
GROUP BY region
ORDER BY total_revenue DESC;

-- Revenue by product category
SELECT
  category,
  SUM(total_amount) AS total_revenue,
  COUNT(DISTINCT order_id) AS total_orders
FROM workspace.default.silver_sales
GROUP BY category
ORDER BY total_revenue DESC;

-- Top ten products by revenue
SELECT
  product_id,
  product_name,
  SUM(total_amount) AS total_revenue,
  SUM(quantity) AS units_sold
FROM workspace.default.silver_sales
GROUP BY product_id, product_name
ORDER BY total_revenue DESC
LIMIT 10;

-- Monthly sales trend
SELECT
  date_format(order_date, 'yyyy-MM') AS sales_month,
  SUM(total_amount) AS total_revenue,
  COUNT(DISTINCT order_id) AS total_orders
FROM workspace.default.silver_sales
GROUP BY date_format(order_date, 'yyyy-MM')
ORDER BY sales_month;
