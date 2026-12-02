
- Trong databrick, các cột metadata là các thông tin mô tả về file nguồn (ví dụ: tên file, thời gian sửa đổi cuối cùng, đường dẫn file...). Chúng rất hữu ích cho **data lineage**, **auditing**, và **debugging**.
- Những cột này được tạo ra tự động trong quá trình ingestion nhưng là cột ẩn `_metadata`
- Tuy nhiên, các metadata này **không tự động được thêm vào DataFrame hoặc table dưới dạng các cột thông thường**. Chúng chỉ tồn tại trong cột ẩn `_metadata`.
- Có 2 commonly fields:
    - **`_metadata.file_modification_time`**: The last modification timestamp of the input file
    - **`_metadata.file_name`**: The name of the source file for each row

LINK
[[_rescued_data]]