/*Totaux des commandes et clients regroupés par année d'une part et par pays d'autre part*/  
SELECT t1.year, t2.country, COUNT(DISTINCT t3.id_dim_cust) AS nb_customers,
COUNT(DISTINCT t3.order_number) AS nb_orders 
FROM fact_orders t3
JOIN dim_date t1 ON t3.id_dim_time_order = t1.id_dim_time
JOIN dim_customers t2 ON t3.id_dim_cust = t2.id_dim_cust
GROUP BY GROUPING SETS(t1.year, t2.country)
ORDER BY t1.year;

/*Totaux hiérarchiques des commandes et clients regroupés par année d'une part et par pays d'autre part*/   
SELECT t1.year, t2.country, COUNT(DISTINCT t3.id_dim_cust) AS nb_customers,
COUNT(DISTINCT t3.order_number) AS nb_orders 
FROM fact_orders t3
JOIN dim_date t1 ON t3.id_dim_time_order = t1.id_dim_time
JOIN dim_customers t2 ON t3.id_dim_cust = t2.id_dim_cust
GROUP BY ROLLUP(t1.year, t2.country)
ORDER BY t1.year;

/*Totaux des commandes et clients regroupés par année et par pays toutes combinaisons possibles*/
SELECT t1.year, t2.country, COUNT(DISTINCT t3.id_dim_cust) AS nb_customers,
COUNT(DISTINCT t3.order_number) AS nb_orders
FROM fact_orders t3
JOIN dim_date t1 ON t3.id_dim_time_order = t1.id_dim_time
JOIN dim_customers t2 ON t3.id_dim_cust = t2.id_dim_cust
GROUP BY CUBE(t1.year, t2.country)
ORDER BY t1.year;

/*Totaux des commandes et montants regroupés par par territoire*/
SELECT t2.territory, COUNT(DISTINCT t3.order_number) AS nb_orders, 
SUM(t3.quantity_ordered*t3.price_each) AS totalamount
FROM fact_orders t3
JOIN dim_customers t4 ON t3.id_dim_cust = t4.id_dim_cust
JOIN dim_employees t5 ON t4.id_dim_emp = t5.id_dim_emp
JOIN dim_offices t2 ON t5.id_dim_off = t2.id_dim_off
GROUP BY t2.territory;

/*Vue matérialsée à des fins d'optimisations*/
CREATE MATERIALIZED VIEW IF NOT EXISTS macrobus_stats 
AS SELECT 
t2.territory, COUNT(DISTINCT t3.order_number) AS nb_orders, 
SUM(t3.quantity_ordered*t3.price_each) AS totalamount
FROM fact_orders t3
JOIN dim_customers t4 ON t3.id_dim_cust = t4.id_dim_cust
JOIN dim_employees t5 ON t4.id_dim_emp = t5.id_dim_emp
JOIN dim_offices t2 ON t5.id_dim_off = t2.id_dim_off
GROUP BY t2.territory;

REFRESH MATERIALIZED VIEW macrobus_stats;
SELECT * FROM macrobus_stats;