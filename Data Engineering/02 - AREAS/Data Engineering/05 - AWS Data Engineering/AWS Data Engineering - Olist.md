---
tags: [de, aws, olist, index]
---
# AWS Data Engineering qua Olist

[[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Dự án Olist AWS E2E]] · [[02 - AREAS/Data Engineering/Data Engineering|Bản đồ DE]]

Bản đồ nối kiến thức trong vault với phần thực hành tương ứng của dự án. Hướng dẫn cụ thể và code nằm trong từng phase.

| Chủ đề | Phần thực hành Olist | Ghi chú nền tảng |
| --- | --- | --- |
| Data lake Raw / Silver / Gold | [[01 - PROJECTS/Olist AWS E2E/01 - Planning/Olist - Kiến trúc AWS\|Kiến trúc]] và [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 01 - S3 Raw Ingestion\|Raw ingestion]] | Thiết kế layer, định dạng và partition theo tài liệu dự án |
| Catalog và profiling | [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 02 - Catalog và Profiling\|Phase 2]] | Hiểu schema, grain và vấn đề dữ liệu trước ETL |
| Data Quality và quarantine | [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 03 - Raw to Silver và DQ\|Phase 3]] và [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 05 - DQ at Rest\|Phase 5]] | DQ trong batch và trên dữ liệu đã lưu |
| Fact, dimension, grain | [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 04 - Silver to Gold và Modeling\|Phase 4]] | [[Fact Table]], [[Dimension Table]], [[Fact Measure]] |
| SCD Type 2 và surrogate key | [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 04 - Silver to Gold và Modeling\|Phase 4]] | [[Slowly Changing Dimensions]], [[Surrogate Key (SK)]] |
| Partition pruning và truy vấn | [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 06 - Athena Validation\|Phase 6]] | [[Execution Plan]], [[2 Types of partitioning]] |
| Warehouse và giao dịch nạp dữ liệu | [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 07 - Redshift Warehouse\|Phase 7]] | COPY vào staging, cập nhật warehouse trong transaction theo tài liệu |
| BI và định nghĩa KPI | [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 08 - Power BI Dashboard\|Phase 8]] | [[01 - PROJECTS/Olist AWS E2E/01 - Planning/Olist - Requirements và KPI\|Requirements và KPI]] |
| Orchestration và backfill | [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 09 - Workflow và Backfill\|Phase 9]] | Thứ tự chạy, trạng thái job và phục hồi theo batch |
| Vận hành và chi phí | [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 10 - Operations và Cost\|Phase 10]] | [[01 - PROJECTS/Olist AWS E2E/04 - Operations/Olist - Troubleshooting\|Troubleshooting]] |

Các ghi chú Databricks sẵn có vẫn nằm ở chủ đề riêng; dự án Olist này sử dụng AWS theo tài liệu được cung cấp.
