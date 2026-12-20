CREATE DATABASE macrobus_db;

\connect macrobus_db

CREATE TABLE IF NOT EXISTS dim_productlines (id_dim_prodline SERIAL PRIMARY KEY, 
product_line VARCHAR(35) UNIQUE, text_description TEXT);

INSERT INTO dim_productlines (id_dim_prodline, product_line, text_description)
VALUES (0, 'unknown', 'unknown')
ON CONFLICT (id_dim_prodline) DO NOTHING;

CREATE TABLE IF NOT EXISTS dim_offices (id_dim_off SERIAL PRIMARY KEY, office_code INT UNIQUE, city VARCHAR(15),
country VARCHAR(15), territory VARCHAR(10));

INSERT INTO dim_offices (id_dim_off, office_code, city, country, territory)
VALUES (0, 0, 'unknown', 'unknown', 'unknown')
ON CONFLICT (id_dim_off) DO NOTHING;

CREATE SEQUENCE IF NOT EXISTS id_dim_emp_seq START 1;

CREATE TABLE IF NOT EXISTS dim_employees (id_dim_emp VARCHAR(10) PRIMARY KEY, employee_number INT UNIQUE, 
last_name VARCHAR(25), first_name VARCHAR(25), job_title VARCHAR(25), id_dim_off INT, 
FOREIGN KEY(id_dim_off) REFERENCES dim_offices(id_dim_off));

INSERT INTO dim_employees (id_dim_emp, employee_number, last_name, first_name, job_title, id_dim_off)
VALUES ('EMP0000', 0, 'unknown', 'unknown', 'unknown', 0)
ON CONFLICT (id_dim_emp) DO NOTHING; 

CREATE OR REPLACE FUNCTION generate_id_dim_emp()
RETURNS TRIGGER AS $$
BEGIN
    NEW.id_dim_emp := 'EMP' || LPAD(NEXTVAL('id_dim_emp_seq')::TEXT, 4, '0');
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_id_dim_emp
BEFORE INSERT ON dim_employees
FOR EACH ROW
EXECUTE FUNCTION generate_id_dim_emp();

CREATE SEQUENCE IF NOT EXISTS id_dim_cust_seq START 1;

CREATE TABLE IF NOT EXISTS dim_customers (id_dim_cust VARCHAR(10) PRIMARY KEY, customer_number INT UNIQUE,
contact_last_name VARCHAR(35), contact_first_name VARCHAR(35), city VARCHAR(25), country VARCHAR(25), 
credit_limit NUMERIC(10,2), id_dim_emp VARCHAR(10), FOREIGN KEY(id_dim_emp) REFERENCES dim_employees(id_dim_emp));

INSERT INTO dim_customers (id_dim_cust, customer_number, contact_last_name, contact_first_name, city, country, credit_limit, id_dim_emp)
VALUES ('CUST0000', 0, 'unknown', 'unknown', 'unknown', 'unknown', 0, 'EMP0000')
ON CONFLICT (id_dim_cust) DO NOTHING;

CREATE OR REPLACE FUNCTION generate_id_dim_cust()
RETURNS TRIGGER AS $$
BEGIN
    NEW.id_dim_cust := 'CUST' || LPAD(NEXTVAL('id_dim_cust_seq')::TEXT, 4, '0');
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_id_dim_cust
BEFORE INSERT ON dim_customers
FOR EACH ROW
EXECUTE FUNCTION generate_id_dim_cust();

CREATE TABLE IF NOT EXISTS dim_products (id_dim_prod SERIAL PRIMARY KEY, product_code VARCHAR(20) UNIQUE,
product_name VARCHAR(50), product_description TEXT, quantity_in_stock INT, buy_price NUMERIC(10,2),
msrp NUMERIC(10,2),
id_dim_prodline INT, FOREIGN KEY(id_dim_prodline) REFERENCES dim_productlines(id_dim_prodline));

INSERT INTO dim_products (id_dim_prod, product_code, product_name, product_description, quantity_in_stock, buy_price, msrp, id_dim_prodline)
VALUES (0, 'S0_0000', 'unknown', 'unknown', 0, 0, 0, 0)
ON CONFLICT (id_dim_prod) DO NOTHING;
 
CREATE TABLE IF NOT EXISTS dim_date (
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
    '2003-01-01'::timestamp, 
    '2013-12-31'::timestamp, 
    '1 day'
) AS date
ON CONFLICT (date) DO NOTHING;

INSERT INTO dim_date (id_dim_time, date, year, quarter, month, day, semester)
VALUES (9999, '1900-01-01', 1900, 1, 1, 1, 1)
ON CONFLICT (id_dim_time) DO NOTHING;

CREATE TABLE IF NOT EXISTS fact_orders (id_dim_cust VARCHAR(10), 
FOREIGN KEY (id_dim_cust) REFERENCES dim_customers(id_dim_cust), 
id_dim_prod INT, FOREIGN KEY (id_dim_prod) REFERENCES dim_products(id_dim_prod), 
id_dim_time_order INT, FOREIGN KEY(id_dim_time_order) REFERENCES dim_date(id_dim_time), 
id_dim_time_required INT, FOREIGN KEY(id_dim_time_required) REFERENCES dim_date(id_dim_time),
id_dim_time_shipped INT, FOREIGN KEY(id_dim_time_shipped) REFERENCES dim_date(id_dim_time),
order_number INT, status VARCHAR(50), quantity_ordered INT, price_each NUMERIC(10,2), order_line_number INT, 
PRIMARY KEY(order_number, order_line_number));

CREATE INDEX IF NOT EXISTS idx_fact_cust ON fact_orders(id_dim_cust);
CREATE INDEX IF NOT EXISTS idx_fact_prod ON fact_orders(id_dim_prod);
CREATE INDEX IF NOT EXISTS idx_fact_time_order ON fact_orders(id_dim_time_order);
CREATE INDEX IF NOT EXISTS idx_fact_time_required ON fact_orders(id_dim_time_required);
CREATE INDEX IF NOT EXISTS idx_fact_time_shipped  ON fact_orders(id_dim_time_shipped);