- Khóa dữ liệu là cơ chế trong Database giúp **kiểm soát việc nhiều Transaction (giao dịch) cùng truy cập hoặc thay đổi dữ liệu tại một thời điểm**, nhằm đảm bảo tính nhất quán và tránh xung đột dữ liệu.
- Phạm vi locking: Page Level. Row Level. Table Level
- Đơn giản là khi một Transaction đang thao tác trên dữ liệu, Database có thể khóa dữ liệu đó để ngăn Transaction khác thực hiện các thao tác gây xung đột.
- Có 4 cơ chế lock chính là:
  + Pessimistic Lock: 
	  + Giả định xung đột dễ xảy ra.
	  + Khóa dữ liệu **trước khi chỉnh sửa**, khiến Transaction khác phải chờ nếu thao tác xung đột.
  + Optimistic Lock 
	  + Giả định xung đột ít xảy ra.
	  + **Không khóa dữ liệu trước**, mà kiểm tra khi cập nhật (thường bằng Version). Nếu phát hiện xung đột thì từ chối cập nhật hoặc thử lại.
  + Locking Mode:
    - **Shared Lock (S):** Cho phép nhiều Transaction cùng giữ khóa đọc.
    - **Exclusive Lock (X):** Khóa độc quyền để chỉnh sửa dữ liệu, ngăn các thao tác xung đột.
  + Multi-Version Cocurrency Control (MVCC):
	  + Lưu và quản lý **nhiều phiên bản dữ liệu**.
	  - Transaction đọc phiên bản phù hợp mà không cần chờ Transaction đang ghi trong nhiều trường hợp.