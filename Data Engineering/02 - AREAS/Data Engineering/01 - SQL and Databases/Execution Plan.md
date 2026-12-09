- Là kế hoạch bao gồm chuỗi các hoạt động xử lý yêu cầu (declarative form) 1 cách tối ưu nhất
- Các chuỗi hành động có thể bao gồm
	- Scanning (scanning table): là việc scan toàn bộ từng dòng 1 của toàn bộ table, time complexity tỉ lệ thuận với số lượng row O(n), với bảng có hàng triệu row thì không nên dùng
	- Indexing (đánh chỉ mục index): bản chất là chuyển một hoặc nhiều column sang table mới, mỗi index được ánh xạ sang một hoặc nhiều row trong table chính. Table index được sắp xếp theo thứ tự nên tìm kiếm nhanh hơn. Khác biệt với scanning khi có 'where' và có thể scan với cấu trúc Binary Tree (ngoài ra còn có Hash Index, Bitmap index) 
	- Joining table: query lấy thông tin trên nhiều bảng, đi kèm là 3 thuật toán (physical join algorithms):
	- Partioning Data: Chia table thành các sub-table để giảm không gian tìm kiếm giúp tốc động scanning nhanh hơn, tăng performance khi query, tuy nhiên nhược điểm là khi record được update cx tốn kha khá performance

LINK
[[Physical Join Algorithms]]
[[3 Types of index]]
[[2 Types of partitioning]]
[[Materialized view]]
[[Locking]]