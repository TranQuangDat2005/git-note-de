---
tags: [de, olist, project-phase]
project: Olist AWS E2E
source_section: 8
phase: 2
---

# 8. Phase 2 – Data Catalog & khám phá Raw bằng Athena

[[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 01 - S3 Raw Ingestion|Mục trước]] · [[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Tổng quan Olist]] · [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 03 - Raw to Silver và DQ|Mục sau]]

> Nguồn: [[03 - RESOURCES/Olist AWS E2E/Olist E2E Data Engineering AWS Project|tài liệu đầy đủ]] · Mục 8.

> **Mục tiêu:** "nhìn" được dữ liệu raw bằng SQL để **hiểu dữ liệu trước khi viết ETL** (profiling).

### 8.1. Tạo CSV classifier

Glue → Data Catalog → **Classifiers** → Add classifier:

- Name: `olist_csv` · Type: **CSV** · Delimiter: `,` · Quote symbol: `"` · Column headings: **Has headings**

**Vì sao:** classifier mặc định đôi khi đoán sai header (khi mọi cột đều là string) → tên cột thành `col0, col1...`.

### 8.2. Tạo crawler cho Raw

Glue → **Crawlers** → Create:

| Thiết lập | Giá trị |
| :---- | :---- |
| Name | `<account_id>_olist_raw_crawler` |
| Data source | S3: `s3://<bucket>/raw/olist/` |
| Classifier | `olist_csv` |
| IAM role | `OlistGlueRole` |
| Target database | `olist_raw` |
| Schedule | On demand |
| Advanced → *Create a single schema for each S3 path* | để mặc định |

Run crawler → kết quả: 9 bảng trong `olist_raw`, mỗi bảng có partition key `ingest_date`.

> Khi upload batch mới, cần **chạy lại crawler** (hoặc `MSCK REPAIR TABLE olist_raw.orders;` trong Athena) để Catalog biết partition mới.

### 8.3. Khám phá dữ liệu bằng Athena

Mở Athena (workgroup `olist-wg`, database `olist_raw`). Các query sau giúp học viên **tự phát hiện** các vấn đề chất lượng:

```sql
-- 1. Số dòng theo batch
SELECT ingest_date, count(*) AS n
FROM olist_raw.orders
GROUP BY ingest_date ORDER BY ingest_date;

-- 2. Trạng thái đơn: có giá trị viết hoa không chuẩn?
SELECT order_status, count(*) FROM olist_raw.orders GROUP BY 1 ORDER BY 2 DESC;

-- 3. Trùng order_id?
SELECT order_id, count(*) c FROM olist_raw.orders GROUP BY 1 HAVING count(*) > 1 LIMIT 20;

-- 4. Đơn giao trước khi mua? (crawler để kiểu string → cần cast)
SELECT count(*)
FROM olist_raw.orders
WHERE try_cast(order_delivered_customer_date AS timestamp)
    < try_cast(order_purchase_timestamp AS timestamp);

-- 5. Giá âm / bằng 0
SELECT count(*) FROM olist_raw.order_items WHERE try_cast(price AS double) <= 0;

-- 6. Zip prefix bị mất số 0 đầu
SELECT length(cast(customer_zip_code_prefix AS varchar)) AS len, count(*)
FROM olist_raw.customers GROUP BY 1;

-- 7. Geolocation: nhiều toạ độ cho 1 zip
SELECT geolocation_zip_code_prefix, count(*) c
FROM olist_raw.geolocation GROUP BY 1 ORDER BY c DESC LIMIT 10;

-- 8. Review score ngoài khoảng 1..5
SELECT review_score, count(*) FROM olist_raw.order_reviews GROUP BY 1 ORDER BY 1;
```

> **Bảng `order_reviews` trên Athena có thể bị lệch cột**: comment chứa ký tự xuống dòng bên trong dấu ngoặc kép, mà SerDe CSV của Athena đọc theo từng dòng vật lý. Đây là **lý do thực tế** để không phân tích trực tiếp trên raw CSV: Spark (Glue) đọc được với `multiLine=true`, và từ Silver trở đi dữ liệu ở dạng Parquet nên không còn vấn đề này.

### 8.4. Ghi lại "Data Profiling Report"

Học viên lập bảng tổng hợp vấn đề phát hiện được → **đây chính là đầu vào để viết rule Data Quality ở [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 03 - Raw to Silver và DQ|Phase 3]]**:

| Bảng | Vấn đề | Số dòng | Loại | Hướng xử lý |
| :---- | :---- | :---- | :---- | :---- |
| orders | Trùng order\_id | ... | Duplicate | Dedup |
| orders | Status viết hoa | ... | Fixable | `lower(trim())` |
| orders | Delivered \< purchase | ... | Invalid | Quarantine |
| order\_items | Giá ≤ 0 | ... | Invalid | Quarantine |
| order\_items | seller\_id null | ... | Invalid | Quarantine |
| order\_reviews | Score ∉ \[1..5\] | ... | Invalid | Quarantine |
| customers | State viết thường | ... | Fixable | `upper(trim())` |
| customers/sellers/geo | Zip mất số 0 | ... | Fixable | `lpad(...,5,'0')` |

**Nguyên tắc phân loại lỗi (rất quan trọng):**

1. **Fixable** (sửa được mà không đoán): chuẩn hóa ở Silver.  
2. **Duplicate**: loại bỏ, nhưng **đếm lại** để reconcile.  
3. **Invalid** (không thể sửa mà không bịa dữ liệu): đưa vào Quarantine, không được tự "sửa" (ví dụ đổi giá âm thành dương là **bịa dữ liệu**).

---
