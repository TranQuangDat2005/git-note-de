---
tags: [de, olist, project]
platform: AWS
---
# Olist AWS E2E

Dự án xây dựng nền tảng phân tích thương mại điện tử trên dataset **Olist Brazilian E-Commerce**, với hướng dẫn triển khai từ dữ liệu nguồn đến báo cáo BI.

> [!todo] Bắt đầu tại Phase 0
> Xem [[01 - PROJECTS/Olist AWS E2E/Olist - Checklist triển khai|checklist triển khai]] và [[01 - PROJECTS/Olist AWS E2E/01 - Planning/Olist - Cần chốt trước triển khai|các giá trị cần chốt]], sau đó mở [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 00 - AWS Setup|Phase 0 — AWS Setup]].

## Kiến trúc tổng quan

```mermaid
flowchart LR
    SRC["Olist CSV + Synthetic batches"] --> RAW["S3 Raw"]
    RAW --> ETL["Glue ETL + Data Quality"]
    ETL --> SILVER["S3 Silver"]
    ETL --> Q["Quarantine"]
    SILVER --> MODEL["Glue ETL + Star Schema"]
    MODEL --> GOLD["S3 Gold"]
    GOLD --> RS["Redshift Serverless"]
    RS --> BI["Power BI"]
    GOLD --> ATH["Athena"]
```

**Stack:** S3 · Glue ETL · Glue Data Catalog · Glue Data Quality · Athena · Redshift Serverless · Power BI Desktop.

## Hồ sơ dự án

- [[01 - PROJECTS/Olist AWS E2E/01 - Planning/Olist - Bối cảnh và mục tiêu|Bối cảnh và mục tiêu]]
- [[01 - PROJECTS/Olist AWS E2E/01 - Planning/Olist - Requirements và KPI|Requirements, stakeholder và KPI]]
- [[01 - PROJECTS/Olist AWS E2E/01 - Planning/Olist - Kiến trúc AWS|Kiến trúc AWS và thiết kế các tầng]]
- [[03 - RESOURCES/Olist AWS E2E/Olist - Dataset và nghiệp vụ|Dataset, ERD và nghiệp vụ Olist]]
- [[03 - RESOURCES/Olist AWS E2E/Olist - Synthetic Data Generator|Synthetic Data Generator]]
- [[01 - PROJECTS/Olist AWS E2E/03 - Validation/Olist - Deliverables và nghiệm thu|Deliverables và tiêu chí nghiệm thu]]

## Lộ trình triển khai

| Phase | Hướng dẫn | Đầu ra cần kiểm chứng |
| --- | --- | --- |
| 0 | [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 00 - AWS Setup\|AWS Setup]] | Bucket, IAM role, Athena workgroup, Glue databases và budget theo tài liệu. |
| 1 | [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 01 - S3 Raw Ingestion\|S3 Raw Ingestion]] | 9 file initial load và các batch theo ingest_date, giữ nguyên dữ liệu Raw. |
| 2 | [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 02 - Catalog và Profiling\|Catalog và Profiling]] | Crawler, 9 bảng Raw và báo cáo vấn đề dữ liệu. |
| 3 | [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 03 - Raw to Silver và DQ\|Raw → Silver + DQ]] | Chuẩn hóa, dedup, quarantine; reconciliation và circuit breaker 2%. |
| 4 | [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 04 - Silver to Gold và Modeling\|Silver → Gold + Modeling]] | 4 fact + 4 dim, SCD2 customer và manifest tháng bị ảnh hưởng. |
| 5 | [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 05 - DQ at Rest\|DQ at Rest]] | Ruleset và kết quả kiểm tra trên bảng đã lưu trong Catalog. |
| 6 | [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 06 - Athena Validation\|Athena Validation]] | Query nghiệp vụ, partition pruning và số liệu chuẩn để đối chiếu. |
| 7 | [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 07 - Redshift Warehouse\|Redshift Warehouse]] | Staging → warehouse trong transaction; đối chiếu Athena. |
| 8 | [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 08 - Power BI Dashboard\|Power BI Dashboard]] | 5 trang báo cáo, DAX và số liệu khớp warehouse. |
| 9 | [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 09 - Workflow và Backfill\|Workflow và Backfill]] | Chạy một batch end-to-end, backfill tuần tự và cảnh báo lỗi. |
| 10 | [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 10 - Operations và Cost\|Operations và Cost]] | Kiểm tra chi phí, giới hạn sử dụng và checklist dọn tài nguyên khi kết thúc. |

## Công cụ thực hành

- [[01 - PROJECTS/Olist AWS E2E/Olist - Checklist triển khai|Checklist 11 phase]].
- [[01 - PROJECTS/Olist AWS E2E/01 - Planning/Olist - Cần chốt trước triển khai|Cần chốt trước triển khai]].
- [[01 - PROJECTS/Olist AWS E2E/04 - Operations/Olist - Troubleshooting|Tra cứu lỗi thường gặp]].
- [[01 - PROJECTS/Olist AWS E2E/01 - Planning/Olist - Mở rộng và backlog|Backlog mở rộng sau phần cốt lõi]].

## Liên kết với vault

- [[02 - AREAS/Data Engineering/05 - AWS Data Engineering/AWS Data Engineering - Olist|Bản đồ kiến thức AWS qua Olist]].
- [[03 - RESOURCES/Olist AWS E2E/Olist - Tài nguyên|Tài nguyên và bản gốc]].
- [[01 - PROJECTS/DE Projects|Danh sách dự án DE]] · [[00 - HOME/Home Page|Trang chủ]].
