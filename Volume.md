- Hay còn được gọi là Unity Catalog Volume
- Là đối tượng logic được sử dụng để quản lý, quản trị phân quyền và truy xuất ở cấp độ files trên các cloud object storage (s3, ADLS, ...) ở dạng bảng (tabular) và dạng phi bảng (non-tabular)
- Có 2 loại:
1. Managed Volume: Unity Catalog quản lý cả vị trí lưu trữ và vòng đời file (DROP sẽ xóa cả dữ liệu vật lý sau 7 ngày).
2. External Volume: Trỏ tới đường dẫn cloud storage có sẵn qua External Location (DROP chỉ xóa metadata, giữ nguyên file gốc).
