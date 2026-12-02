
- Là bảng dùng để mô tả các đối tượng, ngữ cảnh liên quan đến nghiệp vụ giúp hỗ trợ phân tích dữ liệu trong Fact table
- Dữ liệu từ Dim không dùng để sinh ra Fact
- Các loại phổ biến:
	1. Conformed Dimension: Có định nghĩa và thuộc tính nhất quán được sử dụng chung trong nhiều fact
	2. Role-playing Dimension: Được tái sử dụng với nhiều vai trò khác nhau trong nghiệp vụ. Các vai trò giống nhau về mặt cấu trúc, bản chất dữ liệu nhưng khác nhau về mặt ý nghĩa nghiệp vụ
	3. Degenerate Dimension: Là định danh nghiệp vụ không có bảng riêng mà được lưu trực tiếp trong fact vì định danh nghiệp vụ không có các thuộc tính mô tả riêng cần tạo bảng Dimension
	4. Junk Dimension: Gom các flag, trạng thái, ... có ít giá trị phân biệt (low cardinality) và thường không có mối liên hệ nghiệp vụ trực tiếp với nhau
	5. Mini-Dimension: là dimension nhỏ được tách ra từ dimension lớn với mục đích quản lý các thuộc tính thay đổi giá trị thường xuyên
	6. Shrunken Dimension: là dimension nhỏ được thu nhỏ từ dimension lớn (giảm số thuộc tính/ số bản ghi hoặc độ chi tiết của grain) để phù hợp hơn với nhu cầu phân tích tổng quát hoặc phạm vi hẹp hơn
	7. Outrigger Dimension: là một dimension được tham chiếu đến bởi một dimension khác thông quá khóa ngoại thay vì được fact tham chiếu trực tiếp (nó sẽ giống như tính chất bắc cầu A -> B -> C)

LINK: 
[[Fact Table]]
[[Slowly Changing Dimensions]]
