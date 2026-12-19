{{ config(
    metricflow=true,
    label='Revenue by region, monthly',
    description='Net revenue, orders and average order value per region and month.',
) }}
SELECT
  DATE_TRUNC('month', ordered_at) AS month,
  customer.region AS region,
  AGG(revenue) AS revenue,
  AGG(orders) AS orders,
  AGG(average_order_value) AS average_order_value
FROM sales
GROUP BY 1, 2
