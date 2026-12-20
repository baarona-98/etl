-- =============================================================================
-- Tests de qualité des données — Retail Sales ETL
-- Exécuter après le chargement complet (dimensions + table de faits)
-- =============================================================================

-- 1. VOLUMES ATTENDUS
-- =============================================================================
SELECT 'dim_customers' AS table_name, count(*) AS lignes, 24785 AS attendu FROM dim_customers
UNION ALL SELECT 'dim_products', count(*), 121 FROM dim_products
UNION ALL SELECT 'dim_regions', count(*), 6 FROM dim_regions
UNION ALL SELECT 'dim_date', count(*), 1827 FROM dim_date
UNION ALL SELECT 'fact_sales', count(*), 120000 FROM fact_sales;

-- 2. SENTINELLES (1 ligne par dimension)
-- =============================================================================
SELECT 'dim_customers' AS table_name, count(*) AS sentinelle FROM dim_customers WHERE id_dim_cust = 0
UNION ALL SELECT 'dim_products', count(*) FROM dim_products WHERE id_dim_prod = 0
UNION ALL SELECT 'dim_regions', count(*) FROM dim_regions WHERE id_dim_reg = 0
UNION ALL SELECT 'dim_date', count(*) FROM dim_date WHERE id_dim_time = 9999;

-- 3. DOUBLONS SUR LES CLÉS MÉTIER
-- =============================================================================
SELECT 'dim_customers' AS table_name, count(*) AS doublons FROM (
    SELECT customer_id FROM dim_customers GROUP BY customer_id HAVING count(*) > 1
) t
UNION ALL SELECT 'dim_products', count(*) FROM (
    SELECT product_id FROM dim_products GROUP BY product_id HAVING count(*) > 1
) t
UNION ALL SELECT 'dim_regions', count(*) FROM (
    SELECT region FROM dim_regions GROUP BY region HAVING count(*) > 1
) t
UNION ALL SELECT 'fact_sales', count(*) FROM (
    SELECT transaction_id FROM fact_sales GROUP BY transaction_id HAVING count(*) > 1
) t;

-- 4. INTÉGRITÉ RÉFÉRENTIELLE (clés orphelines)
-- =============================================================================
SELECT 'id_dim_cust' AS fk, count(*) AS orphelins FROM fact_sales
WHERE id_dim_cust NOT IN (SELECT id_dim_cust FROM dim_customers)
UNION ALL SELECT 'id_dim_prod', count(*) FROM fact_sales
WHERE id_dim_prod NOT IN (SELECT id_dim_prod FROM dim_products)
UNION ALL SELECT 'id_dim_reg', count(*) FROM fact_sales
WHERE id_dim_reg NOT IN (SELECT id_dim_reg FROM dim_regions)
UNION ALL SELECT 'id_dim_time', count(*) FROM fact_sales
WHERE id_dim_time NOT IN (SELECT id_dim_time FROM dim_date);

-- 5. VALEURS NULL DANS LA TABLE DE FAITS
-- =============================================================================
SELECT 'id_dim_cust' AS colonne, count(*) AS nulls FROM fact_sales WHERE id_dim_cust IS NULL
UNION ALL SELECT 'id_dim_prod', count(*) FROM fact_sales WHERE id_dim_prod IS NULL
UNION ALL SELECT 'id_dim_reg', count(*) FROM fact_sales WHERE id_dim_reg IS NULL
UNION ALL SELECT 'id_dim_time', count(*) FROM fact_sales WHERE id_dim_time IS NULL;

-- 6. PLAGES DE VALEURS
-- =============================================================================
SELECT 'quantity <= 0' AS check_name, count(*) FROM fact_sales WHERE quantity <= 0
UNION ALL SELECT 'unit_price <= 0', count(*) FROM fact_sales WHERE unit_price <= 0;

-- 7. DATES NON MAPPÉES (sentinelle 9999)
-- =============================================================================
SELECT 'id_dim_time = 9999' AS check_name, count(*) FROM fact_sales WHERE id_dim_time = 9999;