---
tags: [de, olist, project-phase]
project: Olist AWS E2E
source_section: 11
phase: 5
---

# 11. Phase 5 – Glue Data Quality trên Data Catalog (DQ at rest)

[[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 04 - Silver to Gold và Modeling|Mục trước]] · [[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Tổng quan Olist]] · [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 06 - Athena Validation|Mục sau]]

> Nguồn: [[03 - RESOURCES/Olist AWS E2E/Olist E2E Data Engineering AWS Project|tài liệu đầy đủ]] · Mục 11.

> **Mục tiêu:** bổ sung lớp kiểm tra thứ 2 **trên dữ liệu đã lưu**, phát hiện vấn đề mà kiểm tra từng batch không thấy được.

### 11.1. DQ in transit vs DQ at rest

|  | DQ in transit ([[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 03 - Raw to Silver và DQ\|Phase 3]]\) | DQ at rest ([[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 05 - DQ at Rest\|Phase 5]]\) |
| :---- | :---- | :---- |
| Chạy ở đâu | Bên trong Glue ETL job | Trên bảng của Data Catalog |
| Phạm vi | 1 batch | Toàn bộ bảng (mọi partition) hoặc partition chọn lọc |
| Mạnh về | Chặn dòng lỗi trước khi publish | Kiểm tra toàn cục: trùng **giữa** các batch, phân phối bất thường, toàn vẹn sau tổng hợp |
| Ví dụ | Giá âm, score ngoài khoảng | `order_id` trùng giữa 2 batch, review trung bình tụt bất thường |

### 11.2. Tạo ruleset trên Catalog

Glue → Data Catalog → Tables → `olist_gold.fact_orders` → tab **Data quality** → *Create data quality rules* (có thể bấm **Recommend rules** để Glue gợi ý rule dựa trên thống kê dữ liệu, sau đó chỉnh lại):

```
Rules = [
    RowCount > 0,
    IsComplete "order_id",
    IsUnique "order_id",
    IsComplete "purchase_date_key",
    Completeness "customer_sk" > 0.99,
    ColumnValues "order_status" in ["delivered","shipped","canceled","unavailable","invoiced","processing","created","approved"],
    ColumnValues "order_value" >= 0,
    CustomSql "select count(*) from primary where delivery_days < 0 or delivery_days > 220" = 0,
    Mean "review_score" between 3.5 and 4.8,
    Completeness "delivered_ts" > 0.85
]
```

Ruleset cho `olist_gold.fact_order_items`:

```
Rules = [
    RowCount > 0,
    IsComplete "product_id",
    IsComplete "seller_id",
    ColumnValues "price" > 0,
    ColumnValues "freight_value" >= 0,
    CustomSql "select count(*) from primary where item_total <> price + freight_value" = 0
]
```

Ruleset cho `olist_gold.dim_customer`:

```
Rules = [
    IsUnique "customer_sk",
    IsComplete "customer_unique_id",
    ColumnValues "region" in ["N","NE","CO","SE","S"],
    CustomSql "select count(*) from (select customer_unique_id from primary where is_current = true group by customer_unique_id having count(*) <> 1)" = 0
]
```

**Giải thích một số rule:**

- `IsUnique "order_id"` trên **toàn bảng** bắt được trường hợp dedup sai giữa các batch.  
- `Mean "review_score" between 3.5 and 4.8`: rule **thống kê** – nếu review trung bình tụt đột ngột, có thể là lỗi dữ liệu (map sai cột) hoặc vấn đề nghiệp vụ thật → cần người xem.  
- `CustomSql`: viết SQL tùy ý trên bảng (`primary` là bảng đang kiểm tra) cho các rule nhiều cột.  
- `CustomSql ... delivery_days < 0 or > 220`: chỉ kiểm tra đơn đã giao (đơn chưa giao có `delivery_days` NULL, điều kiện so sánh với NULL không đếm). Lưu ý thêm: `between` trong DQDL là **khoảng mở** (không bao gồm 2 đầu mút).

### 11.3. Chạy & đặt lịch

Trong tab Data quality → *Run* → chọn IAM role `OlistGlueRole` → có thể đặt **schedule** (ví dụ hằng ngày). Kết quả: **Data quality score** (% rule đạt) \+ chi tiết từng rule. Có thể bật publish kết quả lên CloudWatch/EventBridge để gửi cảnh báo.

---
