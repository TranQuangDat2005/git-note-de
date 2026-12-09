- Là cách mà đưa dữ liệu raw thành các Delta table (trong data brick)
- Có 3 phương pháp (method not type):
1. Batch: Phù hợp khi cần đọc và xử lý toàn bộ tập dữ liệu tại thời điểm thực thi (Full Load / Initial Load). Sử dụng SQL (`CREATE TABLE AS SELECT`, `read_files()`) hoặc Python (PySpark `spark.read`). (thường áp dụng cho datasets nhỏ)
2. Incremental Batch: Phù hợp với hàng nghìn files (thousands +). Bỏ qua những file đã load thành công, chỉ đọc và nạp những file mới chưa được xử lý.  Sử dụng `COPY INTO`.
3. Auto Loader (batch/streaming): Phù hợp với workload có quy mô lớn, có khả năng mở rộng đến hàng triệu files/giờ. Tự động phát hiện và nạp các file mới, quản lý trạng thái thông qua Checkpoint. Hỗ trợ SQL (`STREAM read_files()`) và Python (PySpark `cloudFiles`).

LINK
[[Spark Ingestion Code]]
[[COPY INTO]]
[[_metadata]]