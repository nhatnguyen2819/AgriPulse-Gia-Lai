import React from 'react'
import { ShieldCheck } from 'lucide-react'

export default function PrivacyPage() {
  return <div className="page-stack">
    <header className="page-heading">
      <div><p className="eyebrow">THÔNG TIN SỬ DỤNG</p><h1>Quyền riêng tư và giới hạn nghiên cứu</h1></div>
      <ShieldCheck aria-hidden="true" />
    </header>
    <section className="panel page-stack">
      <div><h2>Vị trí và dữ liệu bản đồ</h2><p>Vị trí thiết bị chỉ được yêu cầu khi bạn chủ động bấm định vị và cho phép trình duyệt.</p></div>
      <div><h2>Tài khoản và dữ liệu cá nhân</h2><p>Lịch sử phân tích và phản hồi được lưu theo tài khoản khi bạn xác nhận thao tác. Mỗi tài khoản chỉ xem và quản lý dữ liệu của mình.</p></div>
      <div><h2>Tin tức và nguồn bên ngoài</h2><p>Tiêu đề và phần tóm tắt tin được cung cấp từ nguồn tin; bài viết đầy đủ mở tại trang báo gốc. Dự báo thời tiết phụ thuộc nguồn bên ngoài nên có thể chậm cập nhật hoặc tạm thời không có.</p></div>
      <div><h2>Giới hạn của kết quả</h2><p>Kết quả phục vụ tham khảo và nghiên cứu, phụ thuộc độ phân giải cũng như chất lượng dữ liệu. Điểm đánh giá không phải xác suất thành công, khuyến cáo chính thức hay cam kết năng suất hoặc lợi nhuận; hãy xác minh điều kiện thực tế trước khi áp dụng.</p></div>
      <p className="notice">AgriPulse Gia Lai đang trong quá trình phát triển. Thông tin trên nền tảng không thay thế tư vấn chuyên môn tại địa phương.</p>
    </section>
  </div>
}
