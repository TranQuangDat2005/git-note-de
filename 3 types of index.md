1. B-Tree index (Balanced Tree)
	 - Phổ biến
	 - Dùng khi số lượng các giá trị không lặp lại của cột nhiều (high cardinality)
	 - Tự cân bằng khi dữ liệu column index thay đổi
	 - Độ phức tạp bằng chiều cao của cây. Complexity O(logn)
	 - Các node của cây có link đến nốt cha (có thứ tự), xếp sẵn nên lúc gọi order by (không sort lại chỉ cần scan) 

2. Bitmap index
	* Phù hợp với low cardinality
	* Nó biến các giá trị cần phân biệt thành chuỗi nhị phân 0 1 nên ví dụ chỉ có 2 giá trị khác nhau thì sẽ chỉ có 2 giá trị nhị phân 0 1 tồn tại
	![[Pasted image 20261202214859.png]]

3. Hash index
	* Sử dụng hash function để tạo index table 
	* Phù hợp khi so sánh bằng "="
	* Hash Index không tổ chức dữ liệu theo cấu trúc cây có thứ tự. Thay vào đó, khi tìm kiếm, database đưa giá trị cần tìm qua hàm băm để xác định bucket tương ứng, sau đó truy cập thông tin trong bucket để tìm dữ liệu. 
	![[Pasted image 20261202221401.png]]