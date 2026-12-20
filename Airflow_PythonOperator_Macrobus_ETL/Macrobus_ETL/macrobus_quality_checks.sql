-- =============================================================================
-- Tests de qualité des données — Macrobus ETL
-- Exécuter après le chargement complet (dimensions + table de faits)
-- =============================================================================

-- 1. VOLUMES ATTENDUS
-- =============================================================================
SELECT 'dim_offices' AS table_name, count(*) AS lignes, 8 AS attendu FROM dim_offices
UNION ALL SELECT 'dim_productlines', count(*), 8 FROM dim_productlines
UNION ALL SELECT 'dim_employees', count(*), 24 FROM dim_employees
UNION ALL SELECT 'dim_products', count(*), 111 FROM dim_products
UNION ALL SELECT 'dim_customers', count(*), 129 FROM dim_customers
UNION ALL SELECT 'dim_date', count(*), 4019 FROM dim_date
UNION ALL SELECT 'fact_orders', count(*), 610445 FROM fact_orders;

-- 2. SENTINELLES (1 ligne par dimension)
-- =============================================================================
SELECT 'dim_offices' AS table_name, count(*) AS sentinelle FROM dim_offices WHERE id_dim_off = 0
UNION ALL SELECT 'dim_employees', count(*) FROM dim_employees WHERE id_dim_emp = 'EMP0000'
UNION ALL SELECT 'dim_customers', count(*) FROM dim_customers WHERE id_dim_cust = 'CUST0000'
UNION ALL SELECT 'dim_productlines', count(*) FROM dim_productlines WHERE id_dim_prodline = 0
UNION ALL SELECT 'dim_products', count(*) FROM dim_products WHERE id_dim_prod = 0
UNION ALL SELECT 'dim_date', count(*) FROM dim_date WHERE id_dim_time = 9999;

-- 3. DOUBLONS SUR LES CLÉS MÉTIER
-- =============================================================================
SELECT 'dim_offices' AS table_name, count(*) AS doublons FROM (
    SELECT office_code FROM dim_offices GROUP BY office_code HAVING count(*) > 1
) t
UNION ALL SELECT 'dim_employees', count(*) FROM (
    SELECT employee_number FROM dim_employees GROUP BY employee_number HAVING count(*) > 1
) t
UNION ALL SELECT 'dim_customers', count(*) FROM (
    SELECT customer_number FROM dim_customers GROUP BY customer_number HAVING count(*) > 1
) t
UNION ALL SELECT 'dim_products', count(*) FROM (
    SELECT product_code FROM dim_products GROUP BY product_code HAVING count(*) > 1
) t
UNION ALL SELECT 'fact_orders', count(*) FROM (
    SELECT order_number, order_line_number FROM fact_orders
    GROUP BY order_number, order_line_number HAVING count(*) > 1
) t;

-- 4. INTÉGRITÉ RÉFÉRENTIELLE (clés orphelines)
-- =============================================================================
SELECT 'id_dim_cust' AS fk, count(*) AS orphelins FROM fact_orders
WHERE id_dim_cust NOT IN (SELECT id_dim_cust FROM dim_customers)
UNION ALL SELECT 'id_dim_prod', count(*) FROM fact_orders
WHERE id_dim_prod NOT IN (SELECT id_dim_prod FROM dim_products)
UNION ALL SELECT 'id_dim_time_order', count(*) FROM fact_orders
WHERE id_dim_time_order NOT IN (SELECT id_dim_time FROM dim_date)
UNION ALL SELECT 'id_dim_time_required', count(*) FROM fact_orders
WHERE id_dim_time_required NOT IN (SELECT id_dim_time FROM dim_date)
UNION ALL SELECT 'id_dim_time_shipped', count(*) FROM fact_orders
WHERE id_dim_time_shipped NOT IN (SELECT id_dim_time FROM dim_date);

-- 5. VALEURS NULL DANS LA TABLE DE FAITS
-- =============================================================================
SELECT 'id_dim_cust' AS colonne, count(*) AS nulls FROM fact_orders WHERE id_dim_cust IS NULL
UNION ALL SELECT 'id_dim_prod', count(*) FROM fact_orders WHERE id_dim_prod IS NULL
UNION ALL SELECT 'id_dim_time_order', count(*) FROM fact_orders WHERE id_dim_time_order IS NULL
UNION ALL SELECT 'id_dim_time_required', count(*) FROM fact_orders WHERE id_dim_time_required IS NULL
UNION ALL SELECT 'id_dim_time_shipped', count(*) FROM fact_orders WHERE id_dim_time_shipped IS NULL;

-- 6. PLAGES DE VALEURS
-- =============================================================================
SELECT 'quantity_ordered <= 0' AS check_name, count(*) FROM fact_orders WHERE quantity_ordered <= 0
UNION ALL SELECT 'price_each <= 0', count(*) FROM fact_orders WHERE price_each <= 0;

-- 7. DATES NON MAPPÉES (sentinelle 9999)
-- =============================================================================
SELECT 'id_dim_time_order = 9999' AS check_name, count(*) FROM fact_orders WHERE id_dim_time_order = 9999
UNION ALL SELECT 'id_dim_time_required = 9999', count(*) FROM fact_orders WHERE id_dim_time_required = 9999
UNION ALL SELECT 'id_dim_time_shipped = 9999', count(*) FROM fact_orders WHERE id_dim_time_shipped = 9999;