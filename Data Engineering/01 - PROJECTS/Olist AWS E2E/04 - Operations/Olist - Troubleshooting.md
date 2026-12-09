---
tags: [de, olist, reference]
project: Olist AWS E2E
source_section: 18
---

# 18. Lỗi thường gặp & cách xử lý

[[01 - PROJECTS/Olist AWS E2E/03 - Validation/Olist - Deliverables và nghiệm thu|Mục trước]] · [[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Tổng quan Olist]] · [[01 - PROJECTS/Olist AWS E2E/01 - Planning/Olist - Mở rộng và backlog|Mục sau]]

> Nguồn: [[03 - RESOURCES/Olist AWS E2E/Olist E2E Data Engineering AWS Project|tài liệu đầy đủ]] · Mục 18.

| Triệu chứng | Nguyên nhân thường gặp | Cách xử lý |
| :---- | :---- | :---- |
| Crawler tạo cột `col0, col1...` | Không nhận ra header | Dùng custom CSV classifier ([[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 02 - Catalog và Profiling\|mục 8.1]]), chạy lại crawler |
| `AccessDenied` khi Glue đọc/ghi S3 | Inline policy sai tên bucket | Kiểm tra ARN bucket và `bucket/*` trong policy |
| Bảng reviews lệch cột ở Athena raw | Comment có xuống dòng | Bình thường ở raw; phân tích từ Silver (Parquet) |
| Job DQ báo `ModuleNotFoundError: awsgluedq` | Glue version cũ | Dùng Glue 4.0 trở lên |
| Số dòng Silver gấp đôi sau khi chạy lại | Không purge partition trước khi ghi | Kiểm tra `purge_s3_path` đúng đường dẫn `ingest_date=D/` |
| Athena không thấy partition mới | Catalog chưa cập nhật | Với bảng tạo bằng `getSink(enableUpdateCatalog=True)` tự cập nhật; bảng khác dùng `MSCK REPAIR TABLE` hoặc chạy crawler |
| Join customer ↔ geolocation mất nhiều dòng | Zip mất số 0 đầu | `lpad(zip, 5, '0')` ở cả 2 phía |
| Số đơn tăng vọt sau khi join geolocation | Fan-out do nhiều toạ độ/zip | Aggregate geolocation về 1 dòng/zip trước khi join |
| COPY báo lỗi số cột / kiểu dữ liệu | DDL Redshift khác thứ tự/kiểu cột Parquet | So sánh schema bảng Gold trong Catalog với DDL; xem `sys_load_error_detail` |
| COPY báo không có quyền S3 | Chưa set IAM role default cho namespace | Namespace → Security and encryption → Manage IAM roles → *Set as default* |
| Data API: `permission denied for schema` | User `IAMR:OlistGlueRole` chưa được grant | Chạy các lệnh GRANT ở [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 07 - Redshift Warehouse\|mục 13.5]] |
| Power BI không kết nối được | Workgroup không public / SG chưa mở IP | Bật Publicly accessible, thêm inbound 5439 cho IP hiện tại (IP nhà mạng có thể đổi) |
| Time intelligence DAX trả blank | Chưa Mark as date table | Mark `dim_date` as date table |
| GMV trong Power BI lớn hơn Athena | Lấy SUM từ fact có grain không phù hợp hoặc thiếu filter status | Kiểm tra measure dùng `fact_order_items` và loại canceled/unavailable giống query Athena |

---
