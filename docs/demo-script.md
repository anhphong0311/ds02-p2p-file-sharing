# Kịch bản demo (7–10 phút)

Chuẩn bị: 3 máy trong cùng LAN (hoặc 1 máy chạy nhiều cửa sổ, hoặc Docker). Trên mỗi máy, tạo `.env` từ `.env.example` với cùng `JOIN_KEY`, và đặt `TRACKER_URL=http://<IP máy tracker>:8000`.

Mở sẵn một cửa sổ chạy `tail -f logs/<node>.log` (hoặc `Get-Content logs\peerC.log -Wait`) để giải thích log.

| # | Yêu cầu của đề | Thao tác | Log cần chỉ ra |
|---|---|---|---|
| 1 | Tạo metadata, chia sẻ file | `python -m src.peer.main make-meta samples/demo.bin`, sau đó `... --peer-id peerA seed samples/demo.bin` | `SEEDING file_id=...`; trên tracker: `FILE_REGISTERED`, `ANNOUNCE have=120` |
| 2 | Tải song song từ ≥2 peer | Chạy seeder thứ hai `peerB` (cùng file), sau đó `peerC download demo.bin` | `CHUNK_OK ... source=peerA` xen kẽ `source=peerB`; `DOWNLOAD_COMPLETE sources=peerA:61,peerB:59` |
| 3 | Upload trước khi tải xong | Khi peerC đang tải: `fault_inject.ps1 late-leecher` (peerD) | Trên peerC xuất hiện `CHUNK_SENT to=peerD` **trước** `DOWNLOAD_COMPLETE` |
| 4 | Dừng một nguồn khi đang tải | `fault_inject.ps1 kill-peerA` (hoặc đóng cửa sổ peerA) | peerC: `CHUNK_FAILED source=peerA error=ConnectionRefusedError`, rồi chỉ còn `CHUNK_OK source=peerB`. Tracker sau ~10s: `PEER_EXPIRED peer=peerA` |
| 5 | Chuyển sang nguồn khác | (tiếp tục bước 4) | `DOWNLOAD_COMPLETE` |
| 6 | Phát hiện chunk hỏng | `fault_inject.ps1 bad-seeder`, sau đó cho peer mới tải | `CHUNK_REJECTED source=peerBad reason=hash_mismatch`, `PEER_BANNED peer=peerBad` |
| 7 | Ghép file và kiểm tra hash | – | `DOWNLOAD_COMPLETE ... file_hash=verified`; so sánh bằng `certutil -hashfile downloads\peerC\demo.bin SHA256` (Windows) hoặc `sha256sum` (Linux) |
| + | Resume | Nhấn Ctrl+C khi peerC đang tải, chạy lại cùng lệnh | `STORE_RESUMED have=57`, `DOWNLOAD_START already_have=57` |
| + | Tracker restart | Ctrl+C tracker rồi chạy lại | peer: `TRACKER_DOWN`, sau đó `HEARTBEAT_REJECTED`, `REGISTERED`; tracker: `STATE_RESTORED files=1` |
| + | Bảo mật | Chạy peer với `JOIN_KEY` sai | tracker: `REGISTER_REJECTED reason=bad_join_key` |
| + | Nhân bản tracker | Chạy demo với `-TwoTrackers`, sau đó `fault_inject.ps1 kill-tracker` khi peerC đang tải | peer: `TRACKER_FAILOVER down=http://127.0.0.1:8000`; peerC vẫn `DOWNLOAD_COMPLETE`. Chạy `start-tracker`, peer: `TRACKER_BACK`; tracker: `PEER_REGISTERED` lại |
| + | TLS | Chạy demo với `-Tls` | `PEER_START ... tls=True`. Mở `https://127.0.0.1:8000/api/health` bằng trình duyệt: bị từ chối vì không có chứng chỉ, tracker ghi `TLS_HANDSHAKE_FAILED` |

Lệnh demo đầy đủ: `powershell -ExecutionPolicy Bypass -File scripts\demo_local.ps1 -TwoTrackers -Tls`

**Phân vai khi demo** (mọi thành viên đều phải tham gia):
- **Phong**: kiến trúc, tải song song (bước 2), dừng nguồn và chuyển nguồn (4–5), chunk hỏng (6), resume, kết quả benchmark pipeline.
- **Khánh**: tracker và discovery (bước 1), tracker restart, `JOIN_KEY` sai, nhân bản tracker.
- **Sơn**: tạo metadata (bước 1), upload khi đang tải (bước 3), kiểm tra hash cuối (bước 7), TLS.

Script demo đặt sẵn `--upload-delay 0.3` cho seeder (file 30 MB tải trong khoảng 18 giây) để có đủ thời gian chèn lỗi. Đổi bằng tham số `-Delay`.
