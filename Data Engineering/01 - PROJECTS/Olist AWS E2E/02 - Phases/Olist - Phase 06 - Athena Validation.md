---
tags: [de, olist, project-phase]
project: Olist AWS E2E
source_section: 12
phase: 6
---

# 12. Phase 6 – Phân tích & kiểm thử bằng Athena

[[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 05 - DQ at Rest|Mục trước]] · [[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Tổng quan Olist]] · [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 07 - Redshift Warehouse|Mục sau]]

> Nguồn: [[03 - RESOURCES/Olist AWS E2E/Olist E2E Data Engineering AWS Project|tài liệu đầy đủ]] · Mục 12.

> **Mục tiêu:** trả lời câu hỏi nghiệp vụ trực tiếp trên Gold, đồng thời tạo **"số liệu chuẩn"** để đối chiếu với Redshift & Power BI sau này.

### 12.1. Partition pruning – thấy tận mắt

```sql
-- Query A: không lọc partition
SELECT sum(order_value) FROM olist_gold.fact_orders;

-- Query B: lọc partition
SELECT sum(order_value) FROM olist_gold.fact_orders WHERE order_ym = '2019-11';
```

So sánh **"Data scanned"** của 2 query (hiển thị dưới kết quả). Query B chỉ đọc 1 partition → rẻ hơn, nhanh hơn. Đây là lý do thiết kế partition `order_ym` ở Gold.

### 12.2. Query phân tích nghiệp vụ

```sql
-- Q1. Doanh thu & tăng trưởng theo tháng (MoM)
WITH m AS (
  SELECT order_ym, count(*) AS orders, sum(items_value) AS gmv, sum(order_value) AS order_value
  FROM olist_gold.fact_orders
  WHERE order_status NOT IN ('canceled', 'unavailable')
  GROUP BY order_ym)
SELECT order_ym, orders, gmv,
       round(order_value / orders, 2) AS aov,
       round(100.0 * (gmv - lag(gmv) OVER (ORDER BY order_ym))
             / lag(gmv) OVER (ORDER BY order_ym), 1) AS gmv_mom_pct
FROM m ORDER BY order_ym;

-- Q2. Top 10 category theo GMV năm 2019
SELECT p.category_en, sum(f.price) AS gmv, count(DISTINCT f.order_id) AS orders
FROM olist_gold.fact_order_items f
JOIN olist_gold.dim_product p ON f.product_id = p.product_id
WHERE f.order_ym BETWEEN '2019-01' AND '2019-12'
  AND f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY 1 ORDER BY gmv DESC LIMIT 10;

-- Q3. On-time rate & delivery days theo vùng/bang của khách
SELECT c.region, c.state,
       count(*) AS delivered_orders,
       round(100.0 * avg(CASE WHEN f.is_late THEN 0 ELSE 1 END), 1) AS on_time_pct,
       round(avg(f.delivery_days), 1) AS avg_delivery_days
FROM olist_gold.fact_orders f
JOIN olist_gold.dim_customer c ON f.customer_sk = c.customer_sk
WHERE f.is_delivered
GROUP BY 1, 2 ORDER BY on_time_pct;

-- Q4. Giao trễ ảnh hưởng review thế nào?
SELECT CASE WHEN delay_days <= 0 THEN 'on time'
            WHEN delay_days <= 3 THEN 'late 1-3d'
            WHEN delay_days <= 7 THEN 'late 4-7d'
            ELSE 'late >7d' END AS delay_bucket,
       count(*) AS orders,
       round(avg(review_score), 2) AS avg_score,
       round(100.0 * avg(CASE WHEN review_score <= 2 THEN 1 ELSE 0 END), 1) AS pct_1_2_star
FROM olist_gold.fact_orders
WHERE is_delivered AND review_score IS NOT NULL
GROUP BY 1 ORDER BY 1;

-- Q5. Payment mix & trả góp trung bình
SELECT payment_type, count(*) AS payments, round(sum(payment_value), 0) AS value,
       round(avg(payment_installments), 2) AS avg_installments
FROM olist_gold.fact_payments GROUP BY 1 ORDER BY value DESC;

-- Q6. Tuyến logistics hay trễ nhất (seller state -> customer state), tối thiểu 500 đơn
SELECT s.state AS seller_state, c.state AS customer_state, count(*) AS items,
       round(100.0 * avg(CASE WHEN f.is_late THEN 1 ELSE 0 END), 1) AS late_pct
FROM olist_gold.fact_order_items f
JOIN olist_gold.dim_seller s ON f.seller_id = s.seller_id
JOIN olist_gold.dim_customer c ON f.customer_sk = c.customer_sk
WHERE f.is_late IS NOT NULL
GROUP BY 1, 2 HAVING count(*) >= 500
ORDER BY late_pct DESC LIMIT 15;

-- Q7. Cohort retention: % khách quay lại mua ở tháng thứ N sau lần mua đầu
WITH first_buy AS (
  SELECT customer_unique_id, min(date_trunc('month', purchase_ts)) AS cohort
  FROM olist_gold.fact_orders GROUP BY 1),
act AS (
  SELECT DISTINCT f.customer_unique_id, fi.cohort,
         date_diff('month', fi.cohort, date_trunc('month', f.purchase_ts)) AS month_n
  FROM olist_gold.fact_orders f JOIN first_buy fi USING (customer_unique_id))
SELECT cohort, month_n, count(*) AS customers,
       round(100.0 * count(*) / max(count(*)) OVER (PARTITION BY cohort), 2) AS retention_pct
FROM act
WHERE cohort >= timestamp '2019-01-01' AND month_n <= 6
GROUP BY 1, 2 ORDER BY 1, 2;
```

### 12.3. Lưu "số liệu chuẩn" để reconcile

```sql
SELECT order_ym, count(*) AS orders, sum(order_value) AS order_value,
       sum(CASE WHEN is_late THEN 1 ELSE 0 END) AS late_orders
FROM olist_gold.fact_orders
GROUP BY 1 ORDER BY 1;
```

Download kết quả CSV → dùng ở [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 07 - Redshift Warehouse|Phase 7]] & 8: **số liệu ở Athena, Redshift và Power BI phải khớp nhau**.

> **Athena tips:** luôn lọc partition khi có thể; chỉ `SELECT` cột cần dùng (Parquet là columnar → bớt cột \= bớt dữ liệu scan); dùng `LIMIT` khi khám phá.

---
