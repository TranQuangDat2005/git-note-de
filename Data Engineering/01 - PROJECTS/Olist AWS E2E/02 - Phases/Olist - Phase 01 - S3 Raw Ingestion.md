---
tags: [de, olist, project-phase]
project: Olist AWS E2E
source_section: 7
phase: 1
---

# 7. Phase 1 – Ingest dữ liệu vào S3 Raw zone

[[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 00 - AWS Setup|Mục trước]] · [[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Tổng quan Olist]] · [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 02 - Catalog và Profiling|Mục sau]]

> Nguồn: [[03 - RESOURCES/Olist AWS E2E/Olist E2E Data Engineering AWS Project|tài liệu đầy đủ]] · Mục 7.

> **Mục tiêu:** đưa dữ liệu nguồn lên S3 theo đúng layout `raw/olist/<table>/ingest_date=YYYY-MM-DD/`.

### 7.1. Vì sao layout như vậy?

- **1 folder \= 1 bảng**: crawler/Spark coi mỗi folder là 1 table.  
- **`ingest_date=...`** (Hive-style partition): mỗi batch tách biệt → reprocess đúng batch, xóa đúng batch, biết dữ liệu đến khi nào (lineage).  
- **Không đổi tên cột, không sửa nội dung** ở raw: nếu logic ETL sai, ta luôn có bản gốc để chạy lại.

### 7.2. Initial load – dữ liệu Olist gốc

Coi toàn bộ dữ liệu gốc là batch `ingest_date=2018-11-01`:

```sh
export BUCKET=olist-de-123456789012-tvd
export D=2018-11-01
SRC=./data/olist

declare -A MAP=(
  [orders]=olist_orders_dataset.csv
  [customers]=olist_customers_dataset.csv
  [order_items]=olist_order_items_dataset.csv
  [order_payments]=olist_order_payments_dataset.csv
  [order_reviews]=olist_order_reviews_dataset.csv
  [products]=olist_products_dataset.csv
  [sellers]=olist_sellers_dataset.csv
  [geolocation]=olist_geolocation_dataset.csv
  [product_category_name_translation]=product_category_name_translation.csv
)
for t in "${!MAP[@]}"; do
  aws s3 cp "$SRC/${MAP[$t]}" "s3://$BUCKET/raw/olist/$t/ingest_date=$D/${MAP[$t]}"
done
```

> Windows (PowerShell): dùng `aws s3 cp` tương tự cho từng file, hoặc chạy trong WSL / Git Bash.

### 7.3. Incremental batches – dữ liệu synthetic

Output của generator đã đúng layout, chỉ cần sync:

```sh
aws s3 sync ./output "s3://$BUCKET/raw/olist/"
```

> **Mô phỏng thực tế:** đừng upload hết 26 tháng một lúc khi đang phát triển. Upload initial load \+ 2–3 batch đầu để phát triển & test job; các batch còn lại upload dần để **thấy pipeline incremental hoạt động** ([[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 09 - Workflow và Backfill|Phase 9]] có script backfill).

```sh
# Ví dụ chỉ upload batch tháng 11/2018
aws s3 sync ./output "s3://$BUCKET/raw/olist/" --exclude "*" --include "*ingest_date=2018-12-01/*"
```

### 7.4. Kiểm tra

```sh
aws s3 ls s3://$BUCKET/raw/olist/ --recursive --human-readable --summarize | tail -5
aws s3 ls s3://$BUCKET/raw/olist/orders/
```

---
