---
tags: [de, olist, reference]
project: Olist AWS E2E
source_section: 2
---

# 2. Dataset Olist trên Kaggle

[[01 - PROJECTS/Olist AWS E2E/01 - Planning/Olist - Bối cảnh và mục tiêu|Mục trước]] · [[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Tổng quan Olist]] · [[01 - PROJECTS/Olist AWS E2E/01 - Planning/Olist - Requirements và KPI|Mục sau]]

> Nguồn: [[03 - RESOURCES/Olist AWS E2E/Olist E2E Data Engineering AWS Project|tài liệu đầy đủ]] · Mục 2.

### 2.1. Link

- **Kaggle:** [https\://www\.kaggle.com/datasets/olistbr/brazilian-ecommerce](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

Tải bằng Kaggle CLI (cần file `kaggle.json` – tạo ở Kaggle → Settings → API → Create New Token):

```sh
pip install kaggle
mkdir -p ./data/olist
kaggle datasets download -d olistbr/brazilian-ecommerce -p ./data/olist --unzip
ls ./data/olist
```

### 2.2. Các file và ý nghĩa nghiệp vụ

| File | Số dòng (xấp xỉ) | Grain (1 dòng \= ?) | Ghi chú nghiệp vụ |
| :---- | :---- | :---- | :---- |
| `olist_orders_dataset.csv` | \~99K | 1 đơn hàng | Trạng thái \+ 5 mốc thời gian vòng đời đơn |
| `olist_customers_dataset.csv` | \~99K | 1 `customer_id` (= 1 đơn) | `customer_unique_id` mới là "người" thật |
| `olist_order_items_dataset.csv` | \~113K | 1 item trong đơn | Giá, phí ship, seller của từng item |
| `olist_order_payments_dataset.csv` | \~104K | 1 lần thanh toán | 1 đơn có thể trả bằng nhiều phương thức |
| `olist_order_reviews_dataset.csv` | \~99K | 1 review | Điểm 1–5, comment tiếng Bồ Đào Nha |
| `olist_products_dataset.csv` | \~33K | 1 sản phẩm | Category tiếng Bồ, kích thước, cân nặng |
| `olist_sellers_dataset.csv` | \~3K | 1 seller | Zip, city, state |
| `olist_geolocation_dataset.csv` | \~1M | 1 điểm toạ độ | Nhiều toạ độ cho cùng 1 zip prefix |
| `product_category_name_translation.csv` | 71 | 1 category | Dịch category sang tiếng Anh |

Khoảng thời gian dữ liệu gốc: **09/2016 → 10/2018**.

### 2.3. ERD

```mermaid
erDiagram
    CUSTOMERS ||--o{ ORDERS : "customer_id"
    ORDERS ||--o{ ORDER_ITEMS : "order_id"
    ORDERS ||--o{ ORDER_PAYMENTS : "order_id"
    ORDERS ||--o{ ORDER_REVIEWS : "order_id"
    PRODUCTS ||--o{ ORDER_ITEMS : "product_id"
    SELLERS ||--o{ ORDER_ITEMS : "seller_id"
    CATEGORY_TRANSLATION ||--o{ PRODUCTS : "product_category_name"
    GEOLOCATION }o--o{ CUSTOMERS : "zip_code_prefix"
    GEOLOCATION }o--o{ SELLERS : "zip_code_prefix"
```

&nbsp;

### 2.4. Vòng đời đơn hàng (rất quan trọng để hiểu dữ liệu)

```mermaid
flowchart LR
    P[purchase<br/>order_purchase_timestamp] --> A[approved<br/>order_approved_at]
    A --> C[giao cho carrier<br/>order_delivered_carrier_date]
    C --> D[khách nhận<br/>order_delivered_customer_date]
    P -. cam kết .-> E[order_estimated_delivery_date]
```

&nbsp;

- **Approval time** \= approved − purchase (boleto thường mất 1–3 ngày, thẻ tín dụng vài phút).  
- **Handling time** \= carrier − approved (seller đóng gói).  
- **Transit time** \= delivered − carrier (vận chuyển, phụ thuộc khoảng cách).  
- **Delay** \= delivered − estimated (\> 0 là **giao trễ** → ảnh hưởng mạnh tới review score).

### 2.5. Những "cái bẫy" của dữ liệu gốc (học viên phải xử lý)

| Bẫy | Hệ quả nếu không xử lý | Cách xử lý trong project |
| :---- | :---- | :---- |
| `customer_id` khác nhau cho mỗi đơn, `customer_unique_id` mới là 1 người | Đếm khách hàng sai, không tính được repeat customer | Dùng `customer_unique_id` cho mọi KPI về khách |
| Cột bị sai chính tả: `product_name_lenght`, `product_description_lenght` | Code khó đọc | Rename trong Silver |
| Zip prefix mất số 0 đầu khi mở bằng Excel/pandas (`01037` → `1037`) | Join với geolocation hụt dữ liệu | `lpad(zip, 5, '0')` |
| Geolocation có nhiều toạ độ/1 zip, có toạ độ nằm ngoài Brazil | Join nhân bản dòng (fan-out) | Lọc bounding box Brazil, aggregate về 1 dòng/zip |
| Review comment chứa dấu phẩy, xuống dòng | Đọc CSV bị lệch cột | `multiLine=true`, `quote/escape = "` |
| Một số category không có bản dịch / category null | Mất dữ liệu khi inner join | Left join \+ `coalesce` |
| 1 đơn có nhiều review, `review_id` trùng | Nhân đôi điểm review | Dedup, lấy review mới nhất cho mỗi đơn |
| Đơn `canceled/unavailable` không có ngày giao | Sai KPI giao hàng | KPI giao hàng chỉ tính trên đơn `delivered` |

---
