# Smart Retail
### Hệ thống đếm khách và cảnh báo sức chứa · Đồ án IoT Nhóm 12

Hai cảm biến siêu âm xác định hướng di chuyển qua cửa. ESP32 đếm lượt vào, lượt ra và số người hiện tại, hiển thị trực tiếp trên LCD và gửi số liệu lên dashboard Node-RED qua MQTT.

## Chức năng chính

| Chức năng | Cách hoạt động |
| --- | --- |
| Đếm lượt vào và ra | A rồi B là vào, B rồi A là ra. Cảm biến thứ hai phải phát hiện trong vòng 8 giây. |
| Cảnh báo sức chứa | Đèn đỏ và còi bật khi số người hiện tại vượt giới hạn MAX. |
| Hiển thị số liệu | LCD hiển thị tại chỗ. Dashboard hiển thị lượt vào, lượt ra, số người hiện tại và giới hạn. |
| Set Max và Reset | Dashboard gửi lệnh qua MQTT. Reset có form xác nhận và giữ nguyên giới hạn MAX. |
| Mất kết nối | ESP32 vẫn đếm tại chỗ và gửi lại trạng thái mới nhất khi kết nối lại. |

## Luồng dữ liệu

```text
HC-SR04 A/B → ESP32 → LCD, LED, còi
                 ↕ MQTT (HiveMQ)
              Node-RED ↔ Dashboard Smart Retail
```

## Yêu cầu

- ESP32 DevKit, hai cảm biến HC-SR04, LCD 1602 I²C, hai LED và còi. Có thể dùng Wokwi để mô phỏng.
- VS Code và PlatformIO IDE để build và nạp firmware. Cài Wokwi nếu dùng mô phỏng.
- Node.js, Node-RED và gói `@flowfuse/node-red-dashboard` để chạy dashboard.

## Cài đặt và chạy

### 1. Nạp firmware cho ESP32

Mở thư mục [DemSoLuongKhachVaCanhBao](DemSoLuongKhachVaCanhBao) trong VS Code. Sao chép `include/wifi_config.example.h` thành `include/wifi_config.h`, rồi điền tên và mật khẩu Wi-Fi **2.4 GHz** trong file mới.

Nạp bằng task **Upload** của môi trường `esp32dev`, hoặc chạy trong Terminal PlatformIO:

```powershell
pio run -e esp32dev -t upload
pio device monitor -b 115200
```

Khi Serial Monitor hiện `[MQTT] Connected`, ESP32 đã kết nối broker. LCD sử dụng SDA GPIO21, SCL GPIO22 và địa chỉ I²C mặc định `0x27`.

### 2. Chạy Node-RED

1. Chạy `node-red.cmd` trong PowerShell và mở [Node-RED Editor](http://localhost:1880).
2. Nếu cần, cài `@flowfuse/node-red-dashboard` trong **Manage palette**.
3. Import [Nhom12_NodeRED_TongHop.json](Nhom12_NodeRED_TongHop.json) một lần, rồi bấm **Deploy**.
4. Mở [Dashboard Smart Retail](http://localhost:1880/dashboard/smart-retail). Tab **Nhóm 12 - Smart Retail** chứa toàn bộ flow dự án.

### 3. Mô phỏng với Wokwi

Chạy `pio run -e wokwi`, rồi chọn **Wokwi: Start Simulator** trong VS Code. Để mô phỏng một lượt vào, chỉnh A xuống **5 cm**, rồi chỉnh B xuống **5 cm** trong vòng 8 giây. Đưa cả hai về **100 cm** trước lượt tiếp theo.

Wokwi dùng nhóm topic `group12/wokwi/...`. Dashboard trong file tổng hợp mặc định đọc dữ liệu mạch thật từ `group12/...`.

## MQTT

Broker dùng trong dự án là `broker.hivemq.com:1883`.

| Topic | Dữ liệu |
| --- | --- |
| `group12/middleware/state` | JSON gồm `in`, `out`, `current`, `max`, `output` và `device`. |
| `group12/status` | Trạng thái `online` hoặc `offline`. |
| `group12/control/max` | Lệnh đổi giới hạn từ 1 đến 99. |
| `group12/control/reset` | Lệnh `RESET`. |
| `group12/control/max/ack`, `group12/control/reset/ack` | Phản hồi sau khi xử lý lệnh. |

## Cấu trúc chính

| Thành phần | Đường dẫn |
| --- | --- |
| Mã nguồn ESP32 | [src/main.cpp](DemSoLuongKhachVaCanhBao/src/main.cpp) |
| Cấu hình PlatformIO | [platformio.ini](DemSoLuongKhachVaCanhBao/platformio.ini) |
| Sơ đồ mô phỏng | [diagram.json](DemSoLuongKhachVaCanhBao/diagram.json) |
| Cấu hình Wokwi | [wokwi.toml](DemSoLuongKhachVaCanhBao/wokwi.toml) |
| Mẫu cấu hình Wi-Fi | [wifi_config.example.h](DemSoLuongKhachVaCanhBao/include/wifi_config.example.h) |
| Flow dùng để import | [Nhom12_NodeRED_TongHop.json](Nhom12_NodeRED_TongHop.json) |
