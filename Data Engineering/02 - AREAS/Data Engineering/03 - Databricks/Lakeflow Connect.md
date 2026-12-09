- Là dịch vụ của Databricks dùng để ingest (nạp) dữ liệu từ các hệ thống bên ngoài vào Databricks Delta Lake một cách tự động

- Có những loại source mà lakeflow connect hỗ trợ ingest là:
	* Database connectors (lấy từ những relational database thường như sql server, oracle, postgreSQL,... bằng CDC)
	* SaaS connectors (ingest từ SaaS application như là Jira,...)
	* File connectors (ingest file từ Google Drive, SharePoint, cloud storage)
	* Streaming connectors (ingest dữ liệu streaming như Kafka, RabbitMQ,...)
	* Query-based connectors (đọc dữ liệu bằng query trực tiếp thay vì CDC)
	* Direct Write (Zerobus API) (ứng dụng ghi dữ liệu trực tiếp vào streaming tables)

* Các layer của lakeflow connect:
	1. Fully-managed Connectors 
	2. Lakeflow Pipelines
	3. Community Connectors
	4. Custom Connectors
	5. SQL & Spark APIs
	
	* Quy tắc: luôn bắt đầu bằng tầng được quản lý nhiều nhất. Nếu chưa đáp ứng yêu cầu thì mới xuống tầng thấp hơn để tùy chỉnh

* Nhanh hơn ETL truyền thống 
	* Do sử dụng ( Incremental Reads vs Incremental Writes ), chỉ xử lý dữ liệu mới hoặc dữ liệu thay đổi thay vì load lại toàn bộ dữ liệu => Giảm thời gian ETL, giảm tài nguyên tính toán, tăng khả năng mở rộng
