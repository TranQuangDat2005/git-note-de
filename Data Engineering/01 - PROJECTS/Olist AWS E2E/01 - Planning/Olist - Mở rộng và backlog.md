---
tags: [de, olist, reference]
project: Olist AWS E2E
source_section: 19
---

# 19. Mở rộng (nâng cao)

[[01 - PROJECTS/Olist AWS E2E/04 - Operations/Olist - Troubleshooting|Mục trước]] · [[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Tổng quan Olist]]

> Nguồn: [[03 - RESOURCES/Olist AWS E2E/Olist E2E Data Engineering AWS Project|tài liệu đầy đủ]] · Mục 19.

| Chủ đề | Ý tưởng |
| :---- | :---- |
| **Apache Iceberg** | Chuyển Silver/Gold sang Iceberg trên Glue/Athena → dùng `MERGE INTO` thay cho pattern "latest \+ overwrite partition"; time travel |
| **Late-arriving data / CDC** | Sửa generator để gửi lại đơn khi đổi trạng thái và gửi review ở batch sau → kiểm chứng pipeline xử lý đúng |
| **Step Functions / MWAA** | Thay Glue Workflow bằng Step Functions (retry, branching) hoặc Airflow |
| **Lake Formation** | Phân quyền mức cột/dòng (ví dụ ẩn `customer_unique_id` với nhóm analyst) |
| **Redshift Spectrum** | Truy vấn trực tiếp `olist_gold` từ Redshift qua external schema thay vì COPY – so sánh trade-off |
| **Streaming** | Đẩy order events qua Kinesis Data Streams → Firehose → S3 Raw để mô phỏng near real-time |
| **CI/CD** | Deploy Glue job & SQL bằng CloudFormation/Terraform \+ GitHub Actions |
| **ML** | Dự đoán đơn có nguy cơ giao trễ hoặc review thấp từ `fact_orders` |

---

> **Tài liệu tham khảo:** Kaggle – Brazilian E-Commerce Public Dataset by Olist; AWS Documentation (Amazon S3, AWS Glue, AWS Glue Data Quality – DQDL reference, Amazon Athena, Amazon Redshift Serverless, Redshift Data API); Microsoft Learn – Power BI Amazon Redshift connector, DAX reference.
