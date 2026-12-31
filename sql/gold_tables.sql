-- 1. Sales by Region

CREATE TABLE gold_sales_by_region (
    Region VARCHAR(50),
    Total_Sales NUMERIC(15,2),
    Total_Profit NUMERIC(15,2),
    Total_Quantity INTEGER,
    Total_Orders INTEGER
);

-- 2. Sales by Category

CREATE TABLE gold_sales_by_category (
    Category VARCHAR(100),
    Total_Sales NUMERIC(15,2),
    Total_Profit NUMERIC(15,2),
    Total_Quantity INTEGER,
    Average_Discount NUMERIC(10,2)
);

-- 3. Monthly Sales

CREATE TABLE gold_monthly_sales (
    Order_Year INTEGER,
    Order_Month INTEGER,
    Total_Sales NUMERIC(15,2),
    Total_Profit NUMERIC(15,2),
    Total_Quantity INTEGER
);

-- 4. Sales by Sub-Category

CREATE TABLE gold_sales_by_subcategory (
    Sub_Category VARCHAR(100),
    Total_Sales NUMERIC(15,2),
    Total_Profit NUMERIC(15,2),
    Total_Quantity INTEGER
);

-- 5. Top 10 Products

CREATE TABLE gold_top_10_products (
    Product_ID VARCHAR(50),
    Product_Name TEXT,
    Total_Sales NUMERIC(15,2),
    Total_Profit NUMERIC(15,2),
    Total_Quantity INTEGER
);