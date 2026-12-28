{{ config(
    metricflow=true,
    label='Daily overview',
    description='Sessions, conversion rate, orders, revenue and average order value per day.',
) }}
SELECT
  DATE_TRUNC('day', occurred_at) AS day,
  AGG(sessions) AS sessions,
  AGG(conversion_rate) AS conversion_rate,
  AGG(orders) AS orders,
  AGG(revenue) AS revenue,
  AGG(average_order_value) AS average_order_value
FROM traffic_and_sales
GROUP BY 1
