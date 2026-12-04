
1. Horizontal Partitioning
	 - Chia từ một bảng thành các bảng cùng số cột với số dòng nhỏ hơn (cắt theo chiều ngang)
	 - Thường chia dữ liệu thành nhiều phần trong cùng một hệ quản trị database.
	 - Mục đích để giảm size của table, tăng query performance
	![[Pasted image 20261202230219.png]]


2. Vertical Partitioning
	* Chia 1 bảng nhiều cột thành nhiều bảng partition table ít cột (cắt theo chiều dọc)
	* Ít cột hơn → Kích thước mỗi dòng nhỏ hơn → Một Block chứa được nhiều dòng hơn → Cần đọc ít Block hơn → Giảm Disk I/O → Có thể tăng hiệu năng truy vấn.**
	![[Pasted image 20261202230944.png]]



 Sharding (bổ sung thêm)
	- Chia dữ liệu thành nhiều phần nhỏ gọi là **Shard**.
	- Các shard được phân tán trên nhiều database/server độc lập.
	- Giúp phân tán tải và mở rộng hệ thống theo chiều ngang (Horizontal Scaling).