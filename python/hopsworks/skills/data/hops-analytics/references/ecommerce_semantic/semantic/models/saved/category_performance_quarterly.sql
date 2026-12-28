{{ config(
    metricflow=true,
    label='Category performance, quarterly',
    description='Net revenue, gross profit, gross margin, units and returns per product category and quarter.',
) }}
SELECT
  DATE_TRUNC('quarter', ordered_at) AS quarter,
  product.category AS category,
  AGG(revenue) AS revenue,
  AGG(gross_profit) AS gross_profit,
  AGG(gross_margin) AS gross_margin,
  AGG(units_sold) AS units_sold,
  AGG(returns) AS returns
FROM order_items
GROUP BY 1, 2
