{{ config(
    metricflow=true,
    label='Sales by category, weekly',
    description='Revenue, units, orders and average order value per product category and week.',
) }}
SELECT
  DATE_TRUNC('week', order_ts) AS week,
  category,
  AGG(revenue) AS revenue,
  AGG(units_sold) AS units_sold,
  AGG(orders) AS orders,
  AGG(average_order_value) AS average_order_value
FROM order_lines
GROUP BY 1, 2
