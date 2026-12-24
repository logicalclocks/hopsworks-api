{{ config(
    metricflow=true,
    label='Customer segments, quarterly',
    description='Net revenue, buyers, revenue per buyer and average order value per customer segment and quarter.',
) }}
SELECT
  DATE_TRUNC('quarter', ordered_at) AS quarter,
  customer.segment AS segment,
  AGG(revenue) AS revenue,
  AGG(buyers) AS buyers,
  AGG(revenue_per_buyer) AS revenue_per_buyer,
  AGG(average_order_value) AS average_order_value
FROM sales
GROUP BY 1, 2
