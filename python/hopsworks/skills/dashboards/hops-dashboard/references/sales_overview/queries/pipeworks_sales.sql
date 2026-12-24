-- One row per order line of Pipeworks Supply, from the generated feature group.
SELECT order_id, line_number, order_date, account_id, segment, region, category, product, quantity, net_amount
FROM pipeworks_order_lines_1
