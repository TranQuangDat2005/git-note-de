---
tags: [de, olist, decisions]
project: Olist AWS E2E
status: open
---
# Olist — Cần chốt trước triển khai

[[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Tổng quan dự án]]

Các mục dưới đây cần được thống nhất cho từng môi trường triển khai trước khi thực hành.

## Region AWS

- [ ] Chọn một region và dùng nhất quán cho S3, Glue, Athena, Redshift và CLI.
- Tài liệu: mục 5.4 dùng `ap-southeast-1`, nhưng mục 6.2 ghi `us-east-1`; endpoint mẫu ở phần Redshift/Power BI lại dùng `ap-southeast-1`.
- Tham chiếu: [[01 - PROJECTS/Olist AWS E2E/01 - Planning/Olist - Kiến trúc AWS|kiến trúc]] · [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 00 - AWS Setup|AWS Setup]] · [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 07 - Redshift Warehouse|Redshift]].
- Quyết định: Chưa chốt.

## Tên tài nguyên và tham số

- [ ] Chốt tên bucket thật rồi thay các giá trị mẫu trong CLI, IAM policy và job parameters.
- Tài liệu dùng cả `<account_id>-olist-de` và `olist-de-123456789012-tvd`.
- [ ] Chốt tên Glue database và job rồi đối chiếu giữa phần tạo tài nguyên, crawler, code và workflow.
- Tài liệu có cả `<account_id>_olist_raw` và `olist_raw`; tên job có nơi thêm `<account_id>`, nơi dùng tên mẫu không có tiền tố.
- Tham chiếu: [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 00 - AWS Setup|AWS Setup]] · [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 02 - Catalog và Profiling|Catalog]] · [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 03 - Raw to Silver và DQ|Raw to Silver]] · [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 09 - Workflow và Backfill|Workflow]].
- Quyết định: Chưa chốt.

## Trang dashboard cuối

- [ ] Thống nhất tên và phạm vi trang 5 của Power BI.
- FR-08 gọi là **Customer Retention**; mục 14.5 gọi là **Customer & Payment**, gồm cohort, repeat customer và payment mix.
- Tham chiếu: [[01 - PROJECTS/Olist AWS E2E/01 - Planning/Olist - Requirements và KPI|requirements]] · [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 08 - Power BI Dashboard|dashboard]].
- Quyết định: Chưa chốt.

## Ghi nhận quyết định

| Ngày | Chủ đề | Quyết định | Lý do / bằng chứng |
| --- | --- | --- | --- |
| | | | |
