# Two-Phase Commit Simulator

## Thông tin sinh viên

- Họ và tên: Nguyễn Trung Hiếu
- MSSV: N23DCCN088

## Mục tiêu

Mô phỏng coordinator và ba participant giao tiếp qua TCP. Participant ghi vote và quyết định vào Write-Ahead Log đồng bộ trước khi trả lời; coordinator commit khi mọi participant đồng ý, nếu không thì abort.

## Công nghệ

- Python 3.10 trở lên
- TCP sockets, JSON và `fsync` (thư viện chuẩn)

## Cài đặt

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

## Chạy

```powershell
python two_phase_commit.py
```

Demo tạo WAL tạm thời trong thư mục tạm của hệ điều hành.

## Kiểm thử

```powershell
python -m pytest -q
```
