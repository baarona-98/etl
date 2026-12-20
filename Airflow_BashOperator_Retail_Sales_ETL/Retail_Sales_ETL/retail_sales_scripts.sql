/*Total des transactions et montant total des ventes par region*/
SELECT COUNT(t1.transaction_id) AS total_transaction, 
ROUND(SUM(quantity * unit_price * (1 - discount_pct / 100.0))::numeric, 2) AS total_sales_amount, t2.region
FROM fact_sales t1
JOIN dim_regions t2 ON t1.id_dim_reg = t2.id_dim_reg
GROUP BY t2.region
ORDER BY total_sales_amount;

/*Total des transactions par region et par année*/
SELECT COUNT(t1.transaction_id) AS total_transaction,
t2.region, t3.year
FROM fact_sales t1
JOIN dim_regions t2 ON t1.id_dim_reg = t2.id_dim_reg
JOIN dim_date t3 ON t1.id_dim_time = t3.id_dim_time
GROUP BY t2.region, t3.year;

/*Top 10 des produts les plus vendus*/
SELECT COUNT(t1.transaction_id) AS total_transaction, t2.product_id
FROM fact_sales t1
JOIN dim_products t2 ON t1.id_dim_prod = t2.id_dim_prod
GROUP BY t2.product_id
ORDER BY total_transaction DESC
LIMIT 10;

/*Top 10 des meilleurs clients*/
SELECT COUNT(transaction_id) AS total_transaction, 
ROUND(SUM(quantity * unit_price * (1 - discount_pct / 100.0))::numeric, 2) AS total_sales_amount, id_dim_cust
FROM fact_sales
GROUP BY id_dim_cust
ORDER BY total_sales_amount DESC
LIMIT 10;