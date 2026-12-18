# NiFi Control Center

Web UI quản lý hai NiFi instance độc lập: Apache NiFi 1.13.2 và 1.23.2. Không dùng database, không lưu lịch sử bền vững.

## Chức năng starter
- Dashboard: processor running/invalid, queued FlowFiles, active threads.
- Queue Monitor: Connection status, queued count/size, Back Pressure.
- Bottleneck hints: cảnh báo tức thời theo ngưỡng 80% và 95%.
- Processor Start/Stop có xác nhận.
- Queue Drop Request thủ công, yêu cầu nhập DROP; không có vòng lặp xóa tự động.
- Refresh 15 giây, nhiều instance chọn từ giao diện.

## Chạy
Python 3.10+:
    python -m venv .venv
    source .venv/bin/activate
    pip install -r requirements.txt
Đặt NIFI_INSTANCES_JSON theo mẫu trong .env.example, rồi chạy:
    uvicorn app:app --host 0.0.0.0 --port 8080
Mở http://localhost:8080.

Windows PowerShell: kích hoạt .venv\Scripts\Activate.ps1 và set biến môi trường bằng $env:NIFI_INSTANCES_JSON='[...]'.

## Bảo mật bắt buộc
1. Đổi ngay mật khẩu NiFi đã từng được commit công khai; xóa secrets khỏi Git history bằng quy trình rewrite history sau khi rotate credential.
2. Dùng HTTPS và CA certificate. Không tắt verify_ssl trong production.
3. Tạo tài khoản NiFi riêng, quyền tối thiểu cần thiết.
4. Đặt UI sau VPN/SSO/reverse proxy. Bản starter chưa có đăng nhập riêng, RBAC, CSRF protection hoặc audit log; không expose trực tiếp Internet.
5. Drop Queue có thể làm mất dữ liệu vĩnh viễn; chỉ thao tác sau phê duyệt.

## Tương thích và giới hạn
Dùng các endpoint REST phổ biến: /access/token, /flow/status, /flow/process-groups/root, /flow/connections/{id}/status, /processors/{id}, /processors/{id}/run-status, /flowfile-queues/{id}/drop-requests. Cần kiểm thử thực tế theo TLS, auth và policy của từng hệ thống.
Hiện Flow Explorer chỉ đọc root group; chưa duyệt đệ quy toàn bộ Process Group. Bottleneck là đánh giá snapshot tức thời, chưa so sánh xu hướng nhiều mẫu.
