---
tags: [de, olist, reference]
project: Olist AWS E2E
source_section: 3
---

# 3. Requirement bài toán

[[03 - RESOURCES/Olist AWS E2E/Olist - Dataset và nghiệp vụ|Mục trước]] · [[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Tổng quan Olist]] · [[03 - RESOURCES/Olist AWS E2E/Olist - Synthetic Data Generator|Mục sau]]

> Nguồn: [[03 - RESOURCES/Olist AWS E2E/Olist E2E Data Engineering AWS Project|tài liệu đầy đủ]] · Mục 3.

### 3.1. Stakeholders & câu hỏi nghiệp vụ

| Stakeholder | Câu hỏi cần trả lời |
| :---- | :---- |
| **CEO / Ban điều hành** | GMV, số đơn, AOV theo tháng tăng trưởng thế nào (MoM, YoY)? Black Friday đóng góp bao nhiêu? |
| **Category Manager** | Category nào đóng góp nhiều doanh thu nhất? Category nào tăng/giảm? Tính mùa vụ theo category? |
| **Head of Logistics** | Tỉ lệ giao đúng hạn theo bang/khu vực? Thời gian giao trung bình? Tuyến (seller state → customer state) nào hay trễ? Phí ship chiếm bao nhiêu % giá trị đơn? |
| **Customer Experience (CX)** | Review score trung bình? Giao trễ ảnh hưởng review thế nào? Tỉ lệ review 1–2 sao? |
| **Seller Success** | Seller nào doanh thu cao, seller nào hay giao trễ/bị review thấp? Bao nhiêu seller mới mỗi tháng? |
| **Marketing / CRM** | Bao nhiêu khách quay lại mua lần 2? Retention theo cohort tháng mua đầu tiên? Phương thức thanh toán & số kỳ trả góp phổ biến? |

### 3.2. KPI definitions (thống nhất định nghĩa – "single source of truth")

| KPI | Định nghĩa | Ghi chú |
| :---- | :---- | :---- |
| **Orders** | Số `order_id` distinct | Theo ngày mua (`order_purchase_timestamp`) |
| **GMV** | Σ `price` của item | Không gồm freight; loại đơn `canceled`, `unavailable` khi báo cáo doanh thu thực |
| **Freight** | Σ `freight_value` |  |
| **Order Value** | GMV \+ Freight của đơn |  |
| **AOV** | Σ Order Value / Orders |  |
| **Customers** | Số `customer_unique_id` distinct | **Không** dùng `customer_id` |
| **Repeat Customer Rate** | % khách có ≥ 2 đơn trong kỳ |  |
| **On-time Delivery Rate** | Đơn delivered có `delivered_date ≤ estimated_date` / tổng đơn delivered |  |
| **Avg Delivery Days** | AVG(delivered − purchase) theo ngày | Chỉ đơn delivered |
| **Avg Review Score** | AVG(review\_score) | Mỗi đơn lấy review mới nhất |
| **Cancel Rate** | Đơn `canceled` \+ `unavailable` / tổng đơn |  |
| **Freight Ratio** | Freight / Order Value |  |

### 3.3. Functional Requirements

| ID | Requirement |
| :---- | :---- |
| FR-01 | Ingest đầy đủ 9 file gốc (initial load) và các batch hàng tháng vào S3 Raw, **giữ nguyên bản gốc** (immutable). |
| FR-02 | Chuẩn hóa dữ liệu ở Silver: đúng kiểu dữ liệu, chuẩn hóa text, dedup, sửa lỗi có thể sửa. |
| FR-03 | Dòng vi phạm Data Quality không sửa được phải đưa vào **Quarantine** kèm lý do, không được âm thầm xóa. |
| FR-04 | Nếu tỉ lệ dòng lỗi của 1 bảng \> **2%** → job **dừng** (circuit breaker), không publish dữ liệu xấu xuống downstream. |
| FR-05 | Gold layer theo **Star Schema**: 4 fact \+ 4 dim ([[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 04 - Silver to Gold và Modeling\|mục 10]]). Dim customer theo **SCD Type 2** (khách chuyển địa chỉ). |
| FR-06 | Gold được đăng ký trong Glue Data Catalog và truy vấn được bằng Athena. |
| FR-07 | Gold được load vào Redshift Serverless (schema `dw`), incremental theo tháng bị ảnh hưởng. |
| FR-08 | Dashboard Power BI gồm 5 trang: Executive Overview, Sales & Category, Delivery & Logistics, Customer Experience & Seller, Customer Retention. |
| FR-09 | Toàn bộ pipeline chạy được bằng 1 lệnh cho 1 `ingest_date` (orchestration). |

### 3.4. Non-Functional Requirements

| ID | Requirement | Vì sao |
| :---- | :---- | :---- |
| NFR-01 | **Idempotent**: chạy lại cùng 1 batch ra cùng 1 kết quả, không nhân bản dữ liệu | Retry khi lỗi là chuyện hằng ngày |
| NFR-02 | Lưu Silver/Gold dạng **Parquet \+ Snappy**, partition hợp lý | Giảm chi phí Athena, tăng tốc |
| NFR-03 | **Least privilege** IAM, S3 Block Public Access, mã hoá SSE-S3 | Bảo mật dữ liệu khách hàng |
| NFR-04 | Có **reconciliation**: số dòng raw \= silver \+ quarantine \+ duplicates bị loại | Chứng minh không mất dữ liệu |
| NFR-05 | Chi phí: tắt/xóa tài nguyên sau buổi học, đặt usage limit cho Redshift | Tránh "bill shock" |
| NFR-06 | Code lưu Git, có README, naming convention thống nhất | Làm việc nhóm, review |

### 3.5. Data volume mục tiêu

| Nguồn | Khoảng thời gian | Đơn hàng (xấp xỉ) |
| :---- | :---- | :---- |
| Olist gốc (initial load) | 09/2016 – 10/2018 | \~99K |
| Synthetic (monthly batches) | 11/2018 – 12/2020 | \~1.3–1.6M với tham số mặc định (có thể tăng lên 5M+) |

---
