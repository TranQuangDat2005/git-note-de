---
tags: [de, olist, reference]
project: Olist AWS E2E
source_section: 17
---

# 17. Deliverables & tiêu chí nghiệm thu

[[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 10 - Operations và Cost|Mục trước]] · [[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Tổng quan Olist]] · [[01 - PROJECTS/Olist AWS E2E/04 - Operations/Olist - Troubleshooting|Mục sau]]

> Nguồn: [[03 - RESOURCES/Olist AWS E2E/Olist E2E Data Engineering AWS Project|tài liệu đầy đủ]] · Mục 17.

### 17.1. Deliverables

| \# | Deliverable | Mô tả |
| :---- | :---- | :---- |
| 1 | Git repository | `generator/`, `glue_jobs/`, `sql/redshift/`, `sql/athena/`, `dq_rules/`, `powerbi/`, `docs/`, `README.md` |
| 2 | Architecture diagram | Sơ đồ kiến trúc \+ giải thích lựa chọn dịch vụ |
| 3 | Data Profiling Report | Bảng vấn đề dữ liệu ([[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 02 - Catalog và Profiling\|mục 8.4]]) \+ kết quả validate generator ([[03 - RESOURCES/Olist AWS E2E/Olist - Synthetic Data Generator\|mục 4.7]]) |
| 4 | Data Model document | Star schema, grain từng fact, SCD2, dist/sort key |
| 5 | DQ Report | Ruleset, kết quả theo batch, reconciliation, ví dụ quarantine |
| 6 | Power BI `.pbix` | 5 trang \+ insight |
| 7 | Demo 15 phút | Chạy 1 batch mới end-to-end → refresh dashboard thấy số liệu tháng mới |

### 17.2. Tiêu chí nghiệm thu (checklist kỹ thuật)

| Hạng mục | Tiêu chí đạt |
| :---- | :---- |
| Data Lake | Đúng layout & partition; raw immutable; Silver/Gold Parquet |
| ETL | Chạy lại 1 batch không thay đổi kết quả (chứng minh bằng số liệu trước/sau) |
| Data Quality | Có quarantine \+ lý do; reconciliation `diff = 0`; circuit breaker hoạt động |
| Modeling | Grain rõ ràng; SCD2 đúng (mỗi khách đúng 1 bản `is_current`); không double counting |
| Athena | Query phân tích chạy đúng; chứng minh partition pruning |
| Redshift | Load staging → dw trong transaction; số liệu khớp Athena |
| Power BI | Model sao, measure đúng định nghĩa KPI, số liệu khớp warehouse |
| Orchestration | 1 lệnh chạy cả pipeline; dừng & cảnh báo khi lỗi |
| Security & Cost | Least privilege, không mở `0.0.0.0/0`, có budget & usage limit, đã dọn dẹp |

---
