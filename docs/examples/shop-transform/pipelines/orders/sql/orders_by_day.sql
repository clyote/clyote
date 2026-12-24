-- How many orders each day had, and what they add up to.
SELECT CAST(created_at AS DATE) AS order_day, COUNT(*) AS orders, ROUND(SUM(total), 2) AS revenue
FROM orders
WHERE status <> 'cancelled'
GROUP BY 1
