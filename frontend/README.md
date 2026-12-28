# TaxiFlow Dashboard

React hiển thị dữ liệu vận hành. FastAPI chuyển tiếp các API tổng quan và điều khiển đồng hồ sang dịch vụ HTTP của pipeline. Toàn bộ ứng dụng dashboard mới nằm trong thư mục này.

## Chạy tại máy

Yêu cầu Node.js 20.19+ hoặc 22.12+, Python 3.10+ và API pipeline đang chạy. Các lệnh dưới đây chạy từ thư mục `frontend`.

Terminal FastAPI:

```powershell
python -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
.venv\Scripts\python -m uvicorn backend.main:app --host 127.0.0.1 --port 8000
```

Mặc định FastAPI gọi API pipeline tại `http://127.0.0.1:8080`. Khi API pipeline dùng địa chỉ khác, đặt `$env:TAXIFLOW_UPSTREAM_URL` trong terminal FastAPI trước khi chạy Uvicorn. Lệnh khởi động pipeline và replay nằm trong [README của dự án](../README.md).

Terminal React:

```powershell
npm install
npm run dev
```

Mở [dashboard](http://localhost:5173). Vite chuyển các yêu cầu `/api` sang FastAPI trên cổng 8000.

## Chạy bản build

Chạy `npm install` rồi `npm run build` trước khi khởi động FastAPI. Mở [dashboard tại FastAPI](http://127.0.0.1:8000) và [tài liệu API](http://127.0.0.1:8000/docs). Giữ gateway trên địa chỉ loopback cho phiên local vì các lệnh Start, Pause, Resume, Stop và Speed điều khiển replay thật.

## Các phần chính

- `web/App.jsx` và `web/useOverview.js` quản lý điều hướng, cửa sổ 15 phút và đồng bộ dữ liệu.
- `web/views/` chứa các màn hình nghiệp vụ. `web/components/` chứa bảng, biểu đồ và điều khiển đồng hồ.
- `backend/routes.py` kết nối API pipeline và giữ mã trạng thái/lỗi của upstream. `backend/main.py` khởi tạo gateway và phục vụ Vite build.
