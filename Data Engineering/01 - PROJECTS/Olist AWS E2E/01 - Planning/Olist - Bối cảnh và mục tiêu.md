---
tags: [de, olist, reference]
project: Olist AWS E2E
source_section: 1
---

# 1. Giới thiệu chung

[[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Tổng quan Olist]] · [[03 - RESOURCES/Olist AWS E2E/Olist - Dataset và nghiệp vụ|Mục sau]]

> Nguồn: [[03 - RESOURCES/Olist AWS E2E/Olist E2E Data Engineering AWS Project|tài liệu đầy đủ]] · Mục 1.

### 1.1. Bối cảnh

**Olist** là một marketplace thương mại điện tử của Brazil: kết nối các shop nhỏ (seller) với các sàn lớn. Khách hàng đặt hàng → seller đóng gói → giao cho đơn vị vận chuyển → khách nhận hàng → khách được mời đánh giá (review).

Trong project này, học viên đóng vai **Data Engineer của Olist**. Ban lãnh đạo muốn có một **nền tảng dữ liệu tập trung** để trả lời các câu hỏi về doanh thu, giao hàng, mức độ hài lòng của khách hàng và hiệu quả của seller. Hiện tại dữ liệu nằm rải rác ở các file export CSV từ hệ thống bán hàng (OLTP), mỗi tháng có thêm một batch mới.

### 1.2. Mục tiêu học tập

Sau project, học viên có thể:

| \# | Năng lực | Thể hiện qua |
| :---- | :---- | :---- |
| 1 | Thiết kế Data Lake nhiều tầng (Raw/Bronze → Silver → Gold) trên S3 | Cấu trúc bucket, partition, naming convention |
| 2 | Viết Glue ETL job (PySpark) idempotent, chạy incremental theo batch | Job `raw_to_silver`, `silver_to_gold` |
| 3 | Áp dụng Data Quality: chuẩn hóa, dedup, quarantine, circuit breaker | Ruleset DQDL, bảng quarantine, DQ report |
| 4 | Mô hình hóa dữ liệu phân tích (Star Schema, SCD Type 2, grain) | Thiết kế fact/dim |
| 5 | Truy vấn data lake bằng Athena, tối ưu chi phí scan | SQL phân tích, partition pruning |
| 6 | Load dữ liệu vào Redshift Serverless theo pattern staging → merge | COPY, DELETE \+ INSERT trong transaction |
| 7 | Xây dashboard Power BI trên mô hình sao | Data model, DAX measures, 5 trang báo cáo |
| 8 | Orchestrate pipeline end-to-end | Glue Workflow \+ run properties |

### 1.3. Bức tranh tổng thể

```mermaid
flowchart LR
    A[Kaggle Olist CSV<br/>+ Synthetic Generator] -->|aws s3 cp| B[(S3 Raw<br/>CSV, ingest_date=)]
    B -->|Glue ETL #1<br/>clean + DQ| C[(S3 Silver<br/>Parquet)]
    B -.->|bad rows| Q[(S3 Quarantine)]
    C -->|Glue ETL #2<br/>model| D[(S3 Gold<br/>Star schema Parquet)]
    C & D --- CAT[Glue Data Catalog]
    CAT --> ATH[Athena<br/>ad-hoc / validate]
    D -->|COPY| RS[(Redshift Serverless<br/>dw schema)]
    RS --> PBI[Power BI Desktop]
    WF[Glue Workflow] -. orchestrate .-> B & C & D & RS
```

&nbsp;

---
