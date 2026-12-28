{{ config(
    metricflow=true,
    label='Conversion by device and referrer',
    description='How many sessions of each device and referrer reached each step, and the conversion rate.',
) }}
SELECT
  device,
  referrer,
  AGG(sessions) AS sessions,
  AGG(product_view_sessions) AS product_view_sessions,
  AGG(cart_sessions) AS cart_sessions,
  AGG(checkout_sessions) AS checkout_sessions,
  AGG(purchase_sessions) AS purchase_sessions,
  AGG(conversion_rate) AS conversion_rate
FROM sessions
GROUP BY 1, 2
