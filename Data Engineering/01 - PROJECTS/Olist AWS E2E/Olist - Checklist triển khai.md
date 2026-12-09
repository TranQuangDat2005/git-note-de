---
tags: [de, olist, progress]
project: Olist AWS E2E
---
# Checklist triển khai Olist AWS E2E

[[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Tổng quan dự án]]

Mẫu checklist cho một lần triển khai riêng. Tạo bản sao để ghi tiến độ và bằng chứng thực hành.

Các checkbox dưới đây theo dõi việc thực hiện; chỉ đánh dấu sau khi có kết quả và bằng chứng kiểm chứng.

### Phase 0 — AWS Setup

- [ ] Hoàn thành [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 00 - AWS Setup|AWS Setup]] và lưu bằng chứng.
- Đầu ra: Bucket, IAM role, Athena workgroup, Glue databases và budget theo tài liệu.
- Bằng chứng / ghi chú:

### Phase 1 — S3 Raw Ingestion

- [ ] Hoàn thành [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 01 - S3 Raw Ingestion|S3 Raw Ingestion]] và lưu bằng chứng.
- Đầu ra: 9 file initial load và các batch theo ingest_date, giữ nguyên dữ liệu Raw.
- Bằng chứng / ghi chú:

### Phase 2 — Catalog và Profiling

- [ ] Hoàn thành [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 02 - Catalog và Profiling|Catalog và Profiling]] và lưu bằng chứng.
- Đầu ra: Crawler, 9 bảng Raw và báo cáo vấn đề dữ liệu.
- Bằng chứng / ghi chú:

### Phase 3 — Raw → Silver + DQ

- [ ] Hoàn thành [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 03 - Raw to Silver và DQ|Raw → Silver + DQ]] và lưu bằng chứng.
- Đầu ra: Chuẩn hóa, dedup, quarantine; reconciliation và circuit breaker 2%.
- Bằng chứng / ghi chú:

### Phase 4 — Silver → Gold + Modeling

- [ ] Hoàn thành [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 04 - Silver to Gold và Modeling|Silver → Gold + Modeling]] và lưu bằng chứng.
- Đầu ra: 4 fact + 4 dim, SCD2 customer và manifest tháng bị ảnh hưởng.
- Bằng chứng / ghi chú:

### Phase 5 — DQ at Rest

- [ ] Hoàn thành [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 05 - DQ at Rest|DQ at Rest]] và lưu bằng chứng.
- Đầu ra: Ruleset và kết quả kiểm tra trên bảng đã lưu trong Catalog.
- Bằng chứng / ghi chú:

### Phase 6 — Athena Validation

- [ ] Hoàn thành [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 06 - Athena Validation|Athena Validation]] và lưu bằng chứng.
- Đầu ra: Query nghiệp vụ, partition pruning và số liệu chuẩn để đối chiếu.
- Bằng chứng / ghi chú:

### Phase 7 — Redshift Warehouse

- [ ] Hoàn thành [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 07 - Redshift Warehouse|Redshift Warehouse]] và lưu bằng chứng.
- Đầu ra: Staging → warehouse trong transaction; đối chiếu Athena.
- Bằng chứng / ghi chú:

### Phase 8 — Power BI Dashboard

- [ ] Hoàn thành [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 08 - Power BI Dashboard|Power BI Dashboard]] và lưu bằng chứng.
- Đầu ra: 5 trang báo cáo, DAX và số liệu khớp warehouse.
- Bằng chứng / ghi chú:

### Phase 9 — Workflow và Backfill

- [ ] Hoàn thành [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 09 - Workflow và Backfill|Workflow và Backfill]] và lưu bằng chứng.
- Đầu ra: Chạy một batch end-to-end, backfill tuần tự và cảnh báo lỗi.
- Bằng chứng / ghi chú:

### Phase 10 — Operations và Cost

- [ ] Hoàn thành [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 10 - Operations và Cost|Operations và Cost]] và lưu bằng chứng.
- Đầu ra: Kiểm tra chi phí, giới hạn sử dụng và checklist dọn tài nguyên khi kết thúc.
- Bằng chứng / ghi chú:

## Nghiệm thu cuối dự án

- [ ] Đối chiếu [[01 - PROJECTS/Olist AWS E2E/03 - Validation/Olist - Deliverables và nghiệm thu|deliverables và tiêu chí nghiệm thu]].
- [ ] Lưu demo, số liệu reconcile, ảnh hoặc log kiểm thử vào hồ sơ dự án.
