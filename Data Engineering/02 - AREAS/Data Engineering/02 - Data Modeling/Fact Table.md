
- Là bảng ghi nhận các sự kiện hoặc trạng thái của một quy trình nghiệp vụ tại một mức độ chi tiết xác định (Grain), thường chứa các khóa ngoại tham chiếu đến Dimension và các chỉ số đo lường (Measures).
- 4 loại fact phổ biến:
	1. Transaction Fact: Ghi nhận từng sự kiện nghiệp vụ (Mỗi row giao dịch bán hàng)
	2. Periodic Snapshot Fact: Ghi nhận trạng thái theo chu kỳ (Doanh thu mỗi ngày, tồn kho cuối tháng)
	3. Accumulating Snapshot Fact: Theo dõi tiến trình của 1 quy trình nhiều bước (theo vòng đời) (Đơn hàng từ lúc tạo đến khi giao)
	4. Factless Fact: Có sự kiện, nhưng không có Measure số học nhưng vẫn phân tích được bằng cách đếm các sự kiện (aggregate).

LINK:
[[Dimension Table]]
[[Fact Measure]]