---
tags: [de, olist, project-phase]
project: Olist AWS E2E
source_section: 14
phase: 8
---

# 14. Phase 8 – Dashboard với Power BI Desktop

[[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 07 - Redshift Warehouse|Mục trước]] · [[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Tổng quan Olist]] · [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 09 - Workflow và Backfill|Mục sau]]

> Nguồn: [[03 - RESOURCES/Olist AWS E2E/Olist E2E Data Engineering AWS Project|tài liệu đầy đủ]] · Mục 14.

> **Mục tiêu:** dashboard 5 trang trả lời các câu hỏi ở [[01 - PROJECTS/Olist AWS E2E/01 - Planning/Olist - Requirements và KPI|mục 3.1]], số liệu khớp với Athena/Redshift.

### 14.1. Kết nối

1. Power BI Desktop → **Get data** → *More...* → **Database** → **Amazon Redshift** → Connect.  
2. **Server:** `olist-rs-wg.<account_id>.ap-southeast-1.redshift-serverless.amazonaws.com:5439` · **Database:** `dev`.  
3. **Data Connectivity mode: Import**.  
4. Credentials: chọn *Amazon Redshift* → user `bi_reader` \+ password.  
5. Navigator → chọn: `dim_date`, `dim_customer`, `dim_product`, `dim_seller`, `fact_orders`, `fact_order_items`, `fact_payments`, `fact_reviews`, `v_cohort_retention` → **Transform Data**.

**Import hay DirectQuery?**

|  | Import | DirectQuery |
| :---- | :---- | :---- |
| Tốc độ tương tác | Rất nhanh (dữ liệu trong bộ nhớ) | Phụ thuộc Redshift, mỗi click là 1 query |
| Chi phí Redshift | Chỉ tốn khi refresh | Tốn mỗi lần người dùng tương tác |
| Độ tươi dữ liệu | Theo lịch refresh | Real-time |
| **Phù hợp project** | Dữ liệu cập nhật theo batch tháng | Không cần |

### 14.2. Power Query (Transform Data)

- Bỏ cột không dùng cho báo cáo (ví dụ `review_comment_title`, `review_comment_message` trong `fact_reviews`) → giảm dung lượng model.  
- Kiểm tra kiểu dữ liệu: `date` (Date), các cột tiền (Fixed decimal number), `*_ts` (Date/Time).  
- Đổi tên query cho thân thiện nếu muốn (ví dụ `dw fact_orders` → `fact_orders`).  
- **Close & Apply**.

### 14.3. Data model

Model view → tạo quan hệ (**1 → \***, *Single* cross-filter direction):

| Từ (1) | Đến (\*) |
| :---- | :---- |
| `dim_date[date_key]` | `fact_orders[purchase_date_key]`, `fact_order_items[purchase_date_key]`, `fact_payments[purchase_date_key]`, `fact_reviews[purchase_date_key]` |
| `dim_customer[customer_sk]` | `fact_orders[customer_sk]`, `fact_order_items[customer_sk]` |
| `dim_product[product_id]` | `fact_order_items[product_id]` |
| `dim_seller[seller_id]` | `fact_order_items[seller_id]` |

Thêm:

- `dim_date` → **Mark as date table** (cột `date`) → để các hàm time intelligence hoạt động.  
- Sort `dim_date[month_name]` by `month`; sort `day_name` by `day_of_week`.  
- `dim_customer[state]`, `dim_seller[state]` → Data category: **State or Province**; `lat`/`lng` → Latitude/Longitude.  
- **Ẩn** các cột khóa trên fact (`customer_sk`, `product_id`, `purchase_date_key`...) để người dùng kéo thả từ dim.  
- **Không** nối trực tiếp fact với fact – chúng "nói chuyện" với nhau qua dim chung (date, customer).

### 14.4. DAX measures

Tạo bảng rỗng `_Measures` (Enter data → tên `_Measures`) để chứa measure:

```DAX
Orders = COUNTROWS ( fact_orders )

Valid Orders =
CALCULATE ( [Orders], NOT fact_orders[order_status] IN { "canceled", "unavailable" } )

GMV =
CALCULATE (
    SUM ( fact_order_items[price] ),
    NOT fact_order_items[order_status] IN { "canceled", "unavailable" }
)

Freight =
CALCULATE (
    SUM ( fact_order_items[freight_value] ),
    NOT fact_order_items[order_status] IN { "canceled", "unavailable" }
)

Revenue = [GMV] + [Freight]

AOV = DIVIDE ( [Revenue], [Valid Orders] )

Customers = DISTINCTCOUNT ( fact_orders[customer_unique_id] )

Repeat Customer % =
VAR t =
    ADDCOLUMNS (
        VALUES ( fact_orders[customer_unique_id] ),
        "@n", CALCULATE ( COUNTROWS ( fact_orders ) )
    )
RETURN
    DIVIDE ( COUNTROWS ( FILTER ( t, [@n] >= 2 ) ), COUNTROWS ( t ) )

Delivered Orders = CALCULATE ( [Orders], fact_orders[is_delivered] = TRUE () )

On-time % =
DIVIDE (
    CALCULATE ( [Orders], fact_orders[is_delivered] = TRUE (), fact_orders[is_late] = FALSE () ),
    [Delivered Orders]
)

Avg Delivery Days =
CALCULATE ( AVERAGE ( fact_orders[delivery_days] ), fact_orders[is_delivered] = TRUE () )

Avg Review Score = AVERAGE ( fact_orders[review_score] )

% 1-2 Star =
DIVIDE (
    CALCULATE ( [Orders], fact_orders[review_score] <= 2 ),
    CALCULATE ( [Orders], NOT ISBLANK ( fact_orders[review_score] ) )
)

Cancel Rate % =
DIVIDE ( CALCULATE ( [Orders], fact_orders[order_status] IN { "canceled", "unavailable" } ), [Orders] )

Freight Ratio = DIVIDE ( [Freight], [Revenue] )

Late Item % =
DIVIDE (
    CALCULATE ( COUNTROWS ( fact_order_items ), fact_order_items[is_late] = TRUE () ),
    CALCULATE ( COUNTROWS ( fact_order_items ), NOT ISBLANK ( fact_order_items[is_late] ) )
)

Active Sellers = DISTINCTCOUNT ( fact_order_items[seller_id] )

GMV PY = CALCULATE ( [GMV], SAMEPERIODLASTYEAR ( dim_date[date] ) )

GMV YoY % = DIVIDE ( [GMV] - [GMV PY], [GMV PY] )

GMV PM = CALCULATE ( [GMV], DATEADD ( dim_date[date], -1, MONTH ) )

GMV MoM % = DIVIDE ( [GMV] - [GMV PM], [GMV PM] )

Retention % =
DIVIDE (
    SUM ( v_cohort_retention[customers] ),
    CALCULATE (
        SUM ( v_cohort_retention[customers] ),
        REMOVEFILTERS ( v_cohort_retention[month_n] ),
        v_cohort_retention[month_n] = 0
    )
)
```

&nbsp;

**Giải thích nhanh:**

- `DIVIDE` thay cho `/` để tránh lỗi chia cho 0\.  
- `Repeat Customer %` tính **trong ngữ cảnh filter hiện tại** (ví dụ trong năm 2019: khách mua ≥ 2 đơn trong năm 2019).  
- `GMV` lấy từ `fact_order_items` (grain item) còn `Orders` từ `fact_orders` (grain đơn) – mỗi measure lấy từ fact có **grain phù hợp** → không double counting.  
- `Retention %`: chia số khách của tháng thứ N cho số khách tháng 0 của cùng cohort.

### 14.5. Thiết kế 5 trang dashboard

| Trang | Visual gợi ý | Trả lời câu hỏi |
| :---- | :---- | :---- |
| **1\. Executive Overview** | KPI cards: GMV, Valid Orders, AOV, Customers, On-time %, Avg Review Score · Line: GMV theo tháng \+ GMV PY · Column: Orders theo `day_name` · Slicer: Year, Region | Tổng quan & tăng trưởng, hiệu ứng Black Friday |
| **2\. Sales & Category** | Bar: Top 15 `category_en` theo GMV · Matrix: category × year với GMV YoY % (conditional formatting) · Treemap: GMV theo region/state · Scatter: AOV vs Orders theo category | Category nào dẫn dắt doanh thu, tăng/giảm |
| **3\. Delivery & Logistics** | Filled map: On-time % theo state khách · Column: Avg Delivery Days theo region · Matrix: seller state × customer state với Late Item % · Line: On-time % theo tháng · Card: Freight Ratio | Giao hàng ở đâu tệ, tuyến nào hay trễ |
| **4\. Customer Experience & Seller** | Column: Avg Review Score theo `is_late` · Stacked bar: phân phối review\_score · Table: seller (GMV, Late Item %, Avg Review, items) có sort & filter tối thiểu số item · Line: Active Sellers theo tháng | Giao trễ ảnh hưởng review ra sao; seller nào cần hỗ trợ |
| **5\. Customer & Payment** | Matrix cohort: rows `cohort_month`, columns `month_n` (0–12), values `Retention %` (heatmap) · Card: Repeat Customer % · Donut: payment\_type theo value · Column: phân phối `payment_installments` | Khách có quay lại không; hành vi thanh toán |

**Nguyên tắc trình bày:** mỗi trang có 1 câu hỏi chính làm tiêu đề; KPI ở trên, xu hướng ở giữa, chi tiết ở dưới; dùng cùng bảng màu; tooltip giải thích định nghĩa KPI ([[01 - PROJECTS/Olist AWS E2E/01 - Planning/Olist - Requirements và KPI|mục 3.2]]).

### 14.6. Kiểm tra số liệu & refresh

- Card `Orders` theo từng tháng phải khớp file số liệu chuẩn ([[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 06 - Athena Validation|mục 12.3]]) và query Redshift ([[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 07 - Redshift Warehouse|mục 13.6]]).  
- Sau khi pipeline nạp batch mới → **Home → Refresh** trong Power BI Desktop.

**Checkpoint [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 08 - Power BI Dashboard|Phase 8]]:** file `.pbix` 5 trang, số liệu khớp, mỗi trang có 2–3 insight ghi chú.

---
