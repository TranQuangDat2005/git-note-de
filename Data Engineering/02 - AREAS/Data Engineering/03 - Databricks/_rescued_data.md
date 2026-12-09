
- Là cột đặc biệt của Databricks dùng để lưu các dữ liệu **không khớp với schema** trong quá trình ingestion.
- Thay vì làm job thất bại, Databricks sẽ đưa các giá trị lỗi hoặc cột không xác định vào `_rescued_data`.
- Hữu ích cho **data quality**, **schema evolution** và **debugging**.