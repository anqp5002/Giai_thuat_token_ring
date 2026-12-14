# Kế hoạch 3 sprint — Token Ring Lab

Thời gian từng sprint do nhóm tự chia; chỉ cần giữ đúng thứ tự (sprint sau dựa trên kết quả sprint trước).

| Sprint | Mục tiêu |
|---|---|
| Sprint 1 | Chốt giao thức, gộp tài liệu vào `main`, có vòng token chạy được |
| Sprint 2 | Đủ chịu lỗi, lưu trữ, Chaos Panel; ghép trên 1 máy (mô phỏng) |
| Sprint 3 | Chạy thật trên 4 laptop, đủ 12 TH bắt buộc, đo số liệu, tập demo |

Phân công theo người giữ như mục "Phân công" của README (nhánh `docs/sua-readme-r1`):
**Pham An** (lõi giao thức), **Ho Van Duc** (chịu lỗi), **Khánh Duy Phạm** (lưu trữ + đo số liệu), **HieuNguyen** (giao diện + Chaos Panel).

## Luật chung

- Mỗi việc làm trên nhánh riêng (`core/...`, `fault/...`, `storage/...`, `ui/...`), mở Pull Request, cần 1 người khác review rồi mới merge. Không push thẳng lên `main`.
- Tên message, tên trường lấy đúng theo `docs/PROTOCOL.md`. Muốn đổi thì sửa PROTOCOL trước, báo cả nhóm.
- Cuối mỗi sprint họp ngắn: mỗi người nói xong gì, vướng gì; việc chưa xong chuyển sang sprint sau và ghi lại ở cuối file này.

---

## Sprint 1: Nền móng

**Mục tiêu:** cả nhóm code trên cùng một giao thức; trên 1 máy chạy được 4 node, token chuyền quanh vòng (TH1) và mượn/trả được (TH2).

| Người | Việc | Xong khi |
|---|---|---|
| Pham An | Chốt `docs/PROTOCOL.md` (bản r5 + thuật ngữ) và mục API `RingNode` (mục 12). Merge các nhánh tài liệu vào `main`: `docs/sua-readme-r1`, `docs/protocol`, `docs/thiet-ke-du-lieu-kho`, `docs/tong-hop-cac-truong-hop-token-ring` | `main` có README bản phân công + PROTOCOL + 2 tài liệu thiết kế; **làm đầu tiên**, 3 người kia chờ mốc này |
| Pham An | `token_ring.py`: `RingNode` có `start`/`stop`/`submit`/`snapshot`, `config.json`, TCP giữa các node, chuyền `TOKEN` + `TOKEN_ACK`, `seq`, `epoch`, quy tắc ghi (mục 5, 6) | 4 node chạy trên 1 máy (4 cổng localhost), token chạy đều; `submit` BORROW/RETURN trả đúng mã kết quả |
| Ho Van Duc | Sửa `tổng hợp 12 trường hợp token_ring.md` cho khớp bảng TH1–TH14 của README. Thiết kế `fault.py`: heartbeat, phát hiện `NODE_DEAD`, danh sách thành viên + quorum 3/4 (mục 7, 9, 10 PROTOCOL) | Tài liệu TH khớp README; `fault.py` có heartbeat + danh sách thành viên chạy được với `RingNode` bản đầu |
| Khánh Duy Phạm | `storage.py` theo `THIET_KE_DU_LIEU_KHO.md`: SQLite `inventory.db` (devices, state_metadata, request_results, protocol_state), hàm đọc/ghi mà `RingNode` gọi (mục 12 PROTOCOL) | Có test nhỏ: ghi state, đọc lại, bỏ `request_id` trùng |
| HieuNguyen | Merge dashboard (`tv4/token-ring-dashboard`) qua PR. Nối dashboard với `RingNode` thật qua `snapshot()` + `on_event`; giữ `DemoRing` làm chế độ mô phỏng 1 máy | Dashboard mở được không lỗi ImportError; chọn được chế độ mô phỏng hoặc node thật |

**Demo cuối Sprint 1:** trên 1 máy mở 4 node, thấy token chạy quanh vòng trên dashboard, bấm Mượn/Trả DEV-01 thành công (TH1, TH2).

---

## Sprint 2: Chịu lỗi + Chaos Panel

**Mục tiêu:** đủ cơ chế chịu lỗi; trên 1 máy (mô phỏng) diễn được TH3–TH12 bằng nút Chaos Panel.

| Người | Việc | Xong khi |
|---|---|---|
| Pham An | TH3 (chế độ tắt Token Ring để so sánh), TH5 (hủy token epoch cũ), TH14 (gửi lại cùng `seq`, bỏ token trùng). Chaos hooks phía lõi (mục 11). Review PR của 3 người kia, ghép nhánh | TH3, TH5 đúng kết quả mong đợi trong README; các PR của Sprint 2 được merge |
| Ho Van Duc | Monitor tạo lại token bằng `EPOCH_PROPOSE`/`EPOCH_VOTE` (TH4, TH7); bầu cử vòng khi Monitor sập (TH8); nối tắt vòng (TH6, TH9); `JOIN_REQUEST`/REJOINING (TH10, TH11); khóa ghi khi thiếu quorum (TH12) | TH4, TH6–TH12 chạy đúng trên 1 máy |
| Khánh Duy Phạm | Lưu bản sao state mỗi lần token đi qua; dữ liệu `STATE_SYNC` cho node gia nhập lại (TH10); `request_id` không ghi 2 lần khi gửi lại (TH7). `metrics.py`: thời gian chờ, thời gian một vòng, số message cho mỗi lần vào CS | Tắt/mở lại 1 node, state khớp các node khác; `metrics.py` xuất được số liệu cho dashboard |
| HieuNguyen | Chaos Panel đủ nút: Hủy Token, Fake Lag, Tự tắt khi nhận token, Đóng băng 4s, Cô lập cụm, Tắt/Bật Token Ring. Log message thật (`TOKEN`, `ELECTION`, `JOIN` kèm trường dữ liệu). Observer view hiện số liệu từ `metrics.py` | Mỗi nút kích hoạt đúng TH; log hiện đủ trường |

**Demo cuối Sprint 2:** trên 1 máy chạy lần lượt TH1–TH12 bằng Chaos Panel, đúng cột "Kết quả mong đợi" của README.

---

## Sprint 3: 4 laptop thật + tập demo

**Mục tiêu:** chạy thật trên 4 laptop qua mạng LAN, đủ 12 TH bắt buộc, sẵn sàng trình bày khoảng 15 phút.

| Người | Việc | Xong khi |
|---|---|---|
| Pham An | Dựng mạng 4 laptop (`config.json` với IP thật, mở firewall cổng TCP); chạy thử toàn bộ, sửa lỗi tích hợp; chốt bản `main` dùng để demo | 4 laptop chạy ổn định 15 phút không lỗi |
| Ho Van Duc | Chạy TH4–TH12 trên 4 laptop, chỉnh timeout (heartbeat, `NODE_DEAD`) cho mạng thật; TH13 nếu kịp | Bảng TH có cột "đã chạy thật: Đạt/Không" |
| Khánh Duy Phạm | Đo số liệu trên 4 laptop, so với lý thuyết (độ trễ trung bình N/2 chặng, token chiếm băng thông); làm bảng/biểu đồ cho phần trình bày | Có bảng số liệu đo thật + nhận xét so với slide |
| HieuNguyen | Nút "Chạy kịch bản tự động" (3 hồi, có dừng nghỉ); hoàn thiện Observer view cho máy chiếu; sửa lỗi giao diện khi chạy 4 máy | Bấm 1 nút chạy hết kịch bản 3 hồi |
| Cả nhóm | Slide trình bày + tập demo 3 hồi ít nhất 2 lần; chuẩn bị câu trả lời (Active Monitor lấy từ IEEE 802.5, bầu cử vòng từ slide 12, quorum 3/4) | Tập trọn 2 lần đúng giờ |

**Demo cuối Sprint 3 = buổi trình diễn:** Hồi 1 (TH1–3) → Hồi 2 (TH4–7, TH9) → Hồi 3 (TH8, TH10–12); TH13, TH14 nếu còn giờ.

---

## Việc chuyển sprint

Ghi ở đây mỗi cuối sprint: việc nào chưa xong, chuyển sang sprint nào, ai giữ.

| Sprint | Việc | Chuyển sang | Người |
|---|---|---|---|
| 2 | Chaos Panel nối 6 hook của `RingNode`, TH3 gọi `unsafe_ring.py`, Observer dùng `metrics.py` | Đã tích hợp trong bản S2; cách chạy ở README | HieuNguyen |
| 2 | Đưa dashboard từ `tv4/token-ring-dashboard` vào nhánh tích hợp qua PR | Chỉ lấy phần S2 từ `2c118cb`; không gộp phần diễn tập S3 | HieuNguyen |
| 2 | Chữ ký lưu RETURN có `loan_id` trong PROTOCOL mục 12 | Đã khớp `Storage.save_request` | Khánh Duy Phạm |
| 2 | Ghép storage và core | `main` tại `c70931b` đã có thay đổi core và storage; bản vá `bac3466` tương đương `1299b69`. Phân biệt trạng thái mã và trạng thái PR #5/#7 | Cả nhóm |
| 3 | Chạy thật TH4–TH12 trên 4 laptop, đo số liệu | Sprint 3 | Ho Van Duc, Khánh Duy Phạm |
