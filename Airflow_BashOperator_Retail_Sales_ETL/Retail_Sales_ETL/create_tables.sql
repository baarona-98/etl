CREATE DATABASE retail_sales_db;

\c retail_sales_db

CREATE TABLE IF NOT EXISTS dim_customers(id_dim_cust SERIAL PRIMARY KEY, customer_id VARCHAR(20) UNIQUE, customer_gender VARCHAR(20), customer_age_group VARCHAR(10), customer_segment VARCHAR(20));

INSERT INTO dim_customers (id_dim_cust, customer_id, customer_gender, customer_age_group, customer_segment)
VALUES (0, 'unknown', 'unknown', 'unknown', 'unknown')
ON CONFLICT (id_dim_cust) DO NOTHING;

CREATE TABLE IF NOT EXISTS dim_products(id_dim_prod SERIAL PRIMARY KEY, product_id VARCHAR(10) UNIQUE, 
product_name VARCHAR(30), category VARCHAR(20), brand VARCHAR(10));

INSERT INTO dim_products (id_dim_prod, product_id, product_name, category, brand)
VALUES (0, 'unknown', 'unknown', 'unknown', 'unknown')
ON CONFLICT (id_dim_prod) DO NOTHING;

CREATE TABLE IF NOT EXISTS dim_regions(id_dim_reg SERIAL PRIMARY KEY, region VARCHAR(10) UNIQUE);

INSERT INTO dim_regions (id_dim_reg, region)
VALUES (0, 'unknown')
ON CONFLICT (id_dim_reg) DO NOTHING;
 
CREATE TABLE IF NOT EXISTS dim_date(
    id_dim_time SERIAL PRIMARY KEY,
    date DATE NOT NULL UNIQUE,
    year INT NOT NULL,
    quarter INT NOT NULL,
    quartername VARCHAR(5),
    month INT NOT NULL,
    monthname VARCHAR(20),
    week INT,
    day INT NOT NULL,
    dayname VARCHAR(20),
    day_of_year INT,
    semester INT,
    is_weekend BOOLEAN
);

INSERT INTO dim_date (
    date, year, quarter, quartername, month, monthname, 
    week, day, dayname, day_of_year, semester, is_weekend
)
SELECT 
    date::DATE,
    EXTRACT(YEAR FROM date)::INT,
    EXTRACT(QUARTER FROM date)::INT,
    'Q' || EXTRACT(QUARTER FROM date)::TEXT,
    EXTRACT(MONTH FROM date)::INT,
    TRIM(TO_CHAR(date, 'Month')),
    EXTRACT(WEEK FROM date)::INT,
    EXTRACT(DAY FROM date)::INT,
    TRIM(TO_CHAR(date, 'Day')),
    EXTRACT(DOY FROM date)::INT,
    CASE WHEN EXTRACT(MONTH FROM date) <= 6 THEN 1 ELSE 2 END,
    CASE WHEN EXTRACT(DOW FROM date) IN (0, 6) THEN TRUE ELSE FALSE END
FROM generate_series(
    '2023-01-01'::timestamp, 
    '2027-12-31'::timestamp, 
    '1 day'
) AS date
ON CONFLICT (date) DO NOTHING;

INSERT INTO dim_date (id_dim_time, date, year, quarter, month, day, semester)
VALUES (9999, '1900-01-01', 1900, 1, 1, 1, 1)
ON CONFLICT (id_dim_time) DO NOTHING;

CREATE TABLE IF NOT EXISTS fact_sales(transaction_id VARCHAR(35) PRIMARY KEY,
id_dim_cust INT, FOREIGN KEY (id_dim_cust) REFERENCES dim_customers(id_dim_cust), 
id_dim_prod INT, FOREIGN KEY (id_dim_prod) REFERENCES dim_products(id_dim_prod), 
id_dim_time INT, FOREIGN KEY(id_dim_time) REFERENCES dim_date(id_dim_time), 
id_dim_reg INT, FOREIGN KEY(id_dim_reg) REFERENCES dim_regions(id_dim_reg),
quantity INT, unit_price NUMERIC(10,2), discount_pct INT, payment_method VARCHAR(20), sales_channel VARCHAR(20));

CREATE INDEX IF NOT EXISTS idx_fact_cust ON fact_sales(id_dim_cust);
CREATE INDEX IF NOT EXISTS idx_fact_prod ON fact_sales(id_dim_prod);
CREATE INDEX IF NOT EXISTS idx_fact_time ON fact_sales(id_dim_time);
CREATE INDEX IF NOT EXISTS idx_fact_reg  ON fact_sales(id_dim_reg);