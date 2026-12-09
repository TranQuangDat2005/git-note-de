
- Là kỹ thuật dùng để quản lý sự thay đổi của các thuộc tính trong dim theo thời gian
- 8 loại SCD:
	1. Type 0: Không cho phép thay đổi 
	2. Type 1: Ghi đè giá trị mới lên giá trị cũ, không lưu lịch sử thay đổi.
	3. Type 2: Tạo thành bản ghi mới, không ghi đè
	4. Type 3: Tạo thêm cột để lưu trữ giá trị cũ (lưu lịch sử), bên cạnh giá trị hiện tại 
	5. Type 4: Tách các thuộc tính thường xuyên thay đổi ra một bảng Dimension riêng (Mini-Dimension)
	6. Type 5: Add Mini-Dimension and Type 1 Outrigger (kết hợp type 4 và 1), vẫn có bảng mini-dimension như type 4 và nối sk từ dim chính đến mini-dim, khi phát sinh thay đổi thì sẽ ghi đè khóa tham chiếu tại dim chính tới mini-dim
	7. Type 6: Khi thông tin của một đối tượng thay đổi, tạo thêm bản ghi mới để giữ lại thông tin tại thời điểm thay đổi, đồng thời cập nhật thông tin hiện tại trên tất cả các bản ghi cũ và lưu thêm một cột ghi nhận giá trị trước đó.
	8. Type 7: Sử dụng hai khóa để liên kết Fact với Dimension: một khóa xác định phiên bản thông tin của đối tượng tại thời điểm phát sinh nghiệp vụ, một khóa xác định đối tượng xuyên suốt các lần thay đổi để truy xuất thông tin hiện tại. Ngoài ra có thể có thêm 1 cộtvd current_flag) để nhận diện dòng nào là bản ghi chứa dữ liệu đúng với hiện tại