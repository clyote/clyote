-- One row for each order that was not cancelled.
SELECT id, customer_id, total, status
FROM orders
WHERE status <> 'cancelled'
