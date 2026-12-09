---
tags: [de, olist, project-phase]
project: Olist AWS E2E
source_section: 16
phase: 10
---

# 16. Phase 10 – Vận hành, chi phí & dọn dẹp

[[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 09 - Workflow và Backfill|Mục trước]] · [[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Tổng quan Olist]] · [[01 - PROJECTS/Olist AWS E2E/03 - Validation/Olist - Deliverables và nghiệm thu|Mục sau]]

> Nguồn: [[03 - RESOURCES/Olist AWS E2E/Olist E2E Data Engineering AWS Project|tài liệu đầy đủ]] · Mục 16.

### 16.1. Các yếu tố chi phí chính

| Dịch vụ | Tính tiền theo | Cách tiết kiệm |
| :---- | :---- | :---- |
| S3 | GB lưu trữ \+ request | Parquet nén tốt; xóa `tmp/`, `athena-results/` cũ (Lifecycle rule) |
| Glue ETL | DPU × thời gian chạy | Bắt đầu với 2 workers; đặt timeout; không bật job chạy định kỳ khi không cần |
| Glue Data Quality | Theo DPU khi chạy đánh giá | Chạy DQ at rest theo nhu cầu, không quá dày |
| Athena | TB dữ liệu scan | Lọc partition, chọn cột, data limit ở workgroup |
| Redshift Serverless | RPU-hours khi có query \+ storage | Base capacity thấp nhất, usage limit, dashboard dùng Import |

Tham khảo giá chính thức trên trang AWS Pricing của từng dịch vụ (khu vực `ap-southeast-1`) và kiểm tra các chương trình free tier/free trial đang áp dụng cho tài khoản.

### 16.2. Checklist dọn dẹp sau khóa học

- [ ] Xóa Redshift Serverless **workgroup** và **namespace** (có thể tạo snapshot trước nếu muốn giữ).  
- [ ] Xóa Glue workflow, triggers, jobs, crawlers, Data Quality rulesets (có schedule).  
- [ ] Xóa EventBridge rule, SNS topic.  
- [ ] Empty & delete S3 bucket.  
- [ ] Xóa Glue databases (`olist_raw`, `olist_silver`, `olist_gold`, `olist_quarantine`).  
- [ ] Xóa IAM roles tạo cho project.  
- [ ] Kiểm tra Billing sau 24h.

---
