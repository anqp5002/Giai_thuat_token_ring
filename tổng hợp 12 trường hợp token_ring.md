# Tổng hợp các trường hợp kiểm thử ứng dụng mượn thiết bị sử dụng Token Ring — hệ thống 4 máy

> **Ghi chú triển khai:** Tài liệu này mô tả hành vi chuẩn theo `docs/PROTOCOL.md` (bản gọn, bám slide). Cơ chế chịu lỗi (heartbeat, phát hiện `NODE_DEAD`, quorum, đổi `epoch`, bầu cử vòng, `JOIN_REQUEST`/`STATE_SYNC`, `REJOINING`) được hiện thực ở `fault.py`.

## 1. Phạm vi và giả định chung

Tài liệu này tổng hợp các trường hợp trình diễn cho ứng dụng mượn/trả thiết bị phòng lab sử dụng Token Ring (hệ thống 4 node `M1..M4`). Mục tiêu là giải thích rõ: hệ thống đang gặp tình huống gì, xử lý theo quy tắc nào trong `docs/PROTOCOL.md`, vì sao cần cách xử lý đó và kết quả nào được xem là đúng.

Các trường hợp bên dưới dựa trên các giả định sau (theo `docs/PROTOCOL.md` §1 và §6):

- **4 node độc lập `M1..M4`:** Mỗi node là một tiến trình (chạy trên 4 cổng localhost trên 1 máy hoặc trên 4 laptop qua mạng LAN), giao tiếp qua TCP (mỗi dòng là một message JSON UTF-8). Số `num` (`1..4`) quy định **thứ tự vòng cố định** `M1 → M2 → M3 → M4 → M1` và dùng để so sánh lớn nhỏ khi bầu cử Monitor.
- **State nằm trong Token (bản gọn, bám slide):** Token mang theo `state` của kho thiết bị (`DEV-01`, `DEV-02`, `DEV-03`), `state_version`, và `recent_requests` (tối đa 50 `request_id` gần nhất). Mỗi node giữ một bản sao cục bộ trong SQLite (`Storage`), không có máy chủ trung tâm.
- **Điều kiện ghi (§6):** Node chỉ được sửa `state` khi đủ cả 3 điều kiện:
  1. Đang giữ Token;
  2. `token.epoch == promised_epoch`;
  3. Đếm được ít nhất `quorum` node sống (tính cả mình, trong đó node sống là node có `HEARTBEAT` trong vòng `NODE_DEAD` giây gần nhất và `status == ACTIVE`).
- **Ngưỡng `quorum = floor(N/2) + 1 = 3/4` cố định:** Quorum `3/4` được dùng cho **đổi `epoch` (§7)**, **bầu Monitor (§8)** và **điều kiện đếm node sống để được phép ghi (`can_write`)**, không dùng để biểu quyết từng thao tác mượn/trả. Không hạ ngưỡng xuống `2/3` hay `2/2` khi có máy sập hoặc phân mảnh mạng, vì hai cụm đều có thể tự cho là đủ điều kiện ghi.
- **Quy tắc xác định kết quả ghi & lý do giao `2 ∩ 3` (§6):**
  - Node giữ yêu cầu trong hàng đợi cục bộ cho tới khi kết quả được xác định theo **một trong hai cách**:
    - **(a) Nhận `TOKEN_ACK`** từ máy kế tiếp cho token mang `state` mới (khi đó `state` mới đã được lưu cục bộ trên ít nhất 2 node: máy gửi và máy nhận);
    - **(b) Lần sau giữ token**, thấy `request_id` đã nằm trong `recent_requests` (trả lại kết quả đã ghi, không ghi lại).
  - Node phải lưu bản sao `state` cục bộ **trước khi** chuyển token hoặc gửi `TOKEN_ACK`. Nhờ vậy, khi một thao tác đã báo `SUCCESS` qua (a), `state` mới nằm trên ít nhất 2 node; khi đổi `epoch`, `quorum` phiếu (`3` trong `4` node) luôn giao với tập `2` node đó (`2 ∩ 3 ≠ ∅`), bảo đảm ít nhất một phiếu giữ `state` mới nhất.
- **Chống token cũ và token trùng:**
  - `epoch` và `promised_epoch`: Token có `epoch < promised_epoch` bị hủy ngay (TH5). `promised_epoch` được lưu bền vững trước khi trả lời `EPOCH_VOTE`.
  - `seq` và `max_seq_seen`: Mỗi lần chuyển token trong cùng một `epoch` tăng `seq` thêm 1. Bên nhận bỏ qua token có `seq <= max_seq_seen` nhưng vẫn gửi lại `TOKEN_ACK{seq}` để chống trùng (TH14).
- **Trạng thái node (§9):** Mỗi node chỉ có 3 trạng thái: `SYNCING`, `ACTIVE`, `REJOINING`. `can_write` là cờ suy ra (`status == ACTIVE` và số node sống `>= quorum`), không phải trạng thái.
- **Mô hình lỗi & đồng hồ:** Xử lý mất message, node sập, node treo tạm thời và phân mảnh mạng đối xứng (không có lỗi Byzantine). Không tin đồng hồ hệ thống giữa các máy; thứ tự sự kiện dựa vào `epoch`, `seq`, `state_version` (Lamport timestamp chỉ dùng sắp xếp log).

## 2. Bảng timeout mặc định (`docs/PROTOCOL.md` §2)

| Tên | Giá trị mặc định | Ý nghĩa |
|---|---|---|
| `HEARTBEAT_INTERVAL` | `1s` | Chu kỳ gửi `HEARTBEAT` tới mọi peer |
| `NODE_DEAD` | `3s` | Quá thời gian này không có `HEARTBEAT` thì coi node đã chết |
| `TOKEN_PASS_DELAY` | `0.5s` | Thời gian giữ token trước khi chuyển tiếp để mắt người theo kịp |
| `ACK_TIMEOUT` | `1s` | Thời gian chờ `TOKEN_ACK`; quá hạn thì gửi lại tối đa `ACK_RETRIES = 2` lần |
| `TOKEN_TIMEOUT` | `6s` | Monitor không thấy token quay về thì nghi mất token và chạy §7 |
| `VOTE_TIMEOUT` | `2s` | Thời gian Monitor chờ phiếu `EPOCH_VOTE` |
| `ELECTION_TIMEOUT` | `3s` | Thời gian initiator chờ `ELECTION` quay về vòng (hoặc chờ `STATE_SYNC` khi `SYNCING`) |

> **Ràng buộc:** Thời gian đóng băng ở TH11 (`4s` với `config.json`, hoặc `6s` với `config_lan.json`) phải lớn hơn `NODE_DEAD` để chắc chắn kích hoạt loại node khỏi vòng.

### Tinh chỉnh timeout cho mạng thật LAN / Radmin VPN (`config_lan.json`)

Khi chạy trên 4 laptop qua Wi-Fi hoặc Radmin VPN (ping ~30–120ms, dễ giật nhẹ), sử dụng file mẫu `config_lan.json` (thay 4 địa chỉ `host` bằng IP thật của 4 laptop và mở firewall cổng `5001–5004`):

| Tên | Localhost (`config.json`) | LAN / Radmin VPN (`config_lan.json`) | Lý do điều chỉnh |
|---|---|---|---|
| `HEARTBEAT_INTERVAL` | `1.0s` | `1.0s` | Giữ nhịp đều 1s, băng thông thấp |
| `NODE_DEAD` | `3.0s` | `4.5s` | Chịu được 4 nhịp trễ/giật Wi-Fi trước khi báo chết |
| `TOKEN_PASS_DELAY` | `0.5s` | `0.6s` | 4 máy ≈ `2.4s`/vòng, dễ quan sát trên máy chiếu |
| `ACK_TIMEOUT` | `1.0s` | `1.5s` | Tránh gửi lại `TOKEN` sớm khi TCP/SQLite hơi chậm |
| `TOKEN_TIMEOUT` | `6.0s` | `8.0s` | Gấp >3 lần chu kỳ 1 vòng (`2.4s`), không báo mất Token giả |
| `VOTE_TIMEOUT` | `2.0s` | `3.0s` | Đủ thời gian gom 3/4 phiếu `EPOCH_VOTE` qua LAN/VPN |
| `ELECTION_TIMEOUT` | `3.0s` | `4.5s` | Khớp `NODE_DEAD`, đủ thời gian cho gói `ELECTION` đi trọn vòng |

## 3. Bảng tổng hợp 14 trường hợp trình diễn

| TH | Nội dung | Kích hoạt | Kết quả mong đợi | Mục PROTOCOL | Đã chạy thật (Đạt/Không) |
|---|---|---|---|---|---|
| TH1 | Vòng rảnh, token luân chuyển | Mở sẵn 4 máy | Token chạy đều quanh vòng | §5 | Đạt (TCP localhost) / Chờ 4 laptop LAN |
| TH2 | Một máy mượn/trả | Thao tác bình thường trên 1 máy | Thao tác thành công khi máy kế tiếp ACK | §5, §6 | Đạt (TCP localhost) / Chờ 4 laptop LAN |
| TH3 | Tranh chấp đồng thời 1 máy chiếu | 4 người bấm Mượn cùng lúc; so sánh khi tắt và bật Token Ring | Bật Token Ring: 1 người mượn được, 3 người bị từ chối; tắt (chế độ không an toàn): có thể nhiều người cùng mượn | §5, §6 (chế độ `unsafe` thuộc dashboard) | Đạt (TCP localhost + Demo unsafe) / Chờ 4 laptop LAN |
| TH4 | Mất token | Nút "Hủy Token" | Monitor đề xuất epoch + 1, đủ 3/4 đồng ý thì sinh token mới | §7, §11 (`drop_token`) | Đạt (TCP localhost) / Chờ 4 laptop LAN |
| TH5 | Token cũ trễ mạng | Nút "Gửi lại Token cũ (Fake Lag)" | Token epoch cũ bị hủy | §5 (bước 1), §7, §11 (`resend_old_token`) | Đạt (TCP localhost) / Chờ 4 laptop LAN |
| TH6 | Máy thường sập lúc rảnh | Tắt app 1 máy | Vòng nối tắt qua máy đó; còn 3/4 nên vẫn Mượn/Trả được | §5 (bước 2, bước 6), §4 (định nghĩa node sống) | Đạt (TCP localhost) / Chờ 4 laptop LAN |
| TH7 | Máy sập lúc đang giữ token | Bật chế độ tự tắt app ngay khi nhận token | Tạo lại token theo TH4; thao tác chưa có ACK thì người dùng gửi lại cùng `request_id`, không bị ghi 2 lần | §5 (bước 6, bước 8), §7, §6 (giới hạn), §11 (`crash_on_next_token`) | Đạt (TCP localhost) / Chờ 4 laptop LAN |
| TH8 | Sập máy Monitor | Tắt app trên máy Monitor | Bầu cử vòng chọn Monitor mới | §8, §7 | Đạt (TCP localhost) / Chờ 4 laptop LAN |
| TH9 | Hai máy sập cùng lúc | Tắt 2 app cùng lúc | 2 máy còn lại nối vòng với nhau nhưng khóa Mượn/Trả vì 2/4 < quorum 3; chỉ xem. Mở lại 1 máy thì ghi trở lại | §6 (quorum, `NO_QUORUM`), §5 (bước 6), §9 | Đạt (TCP localhost) / Chờ 4 laptop LAN |
| TH10 | Máy khởi động lại, vào lại vòng | Mở lại app | `JOIN_REQUEST` và đồng bộ state | §9 | Đạt (TCP localhost) / Chờ 4 laptop LAN |
| TH11 | Máy treo tạm thời | Nút "Đóng băng tiến trình 4s" | Đóng băng 4s lâu hơn NODE_DEAD 3s nên máy bị loại khỏi vòng; hết đóng băng thì bỏ token/liên kết cũ, chuyển REJOINING và JOIN lại như TH10 | §9 (`REJOINING`), §11 (`freeze`) | Đạt (TCP localhost) / Chờ 4 laptop LAN |
| TH12 | Phân mảnh mạng 3-1 và 2-2 | Nút "Cô lập cụm" | 3-1: nhóm 3 máy ghi tiếp, máy lẻ chỉ xem; 2-2: cả hai bên chỉ xem | §10, §6, §7, §8, §11 (`isolate`) | Đạt (TCP localhost) / Chờ 4 laptop LAN |
| TH13 | (tùy chọn) Hợp nhất mạng | Bỏ cô lập | Nhóm thiểu số nhận epoch + state mới rồi vào lại vòng | §9, §10, §11 (`isolate`) | Đạt (TCP localhost, cả Monitor cũ) / Chờ 4 laptop LAN |
| TH14 | (tùy chọn) Mất token/ACK khi chuyển | Nút bỏ message ở tầng ứng dụng | Gửi lại cùng `seq`, bên nhận bỏ token trùng | §5 (bước 2–4), §11 (`drop_next`) | Đạt (TCP localhost) / Chờ 4 laptop LAN |

## 4. Giải thích chi tiết từng trường hợp

### TH1. Vòng rảnh, token luân chuyển

Token liên tục đi quanh vòng `M1 → M2 → M3 → M4 → M1` ngay cả khi không có yêu cầu mượn/trả. Mỗi node nhận `TOKEN` hợp lệ (`epoch >= promised_epoch` và `seq > max_seq_seen`) sẽ cập nhật `max_seq_seen = seq`, lưu bản sao state cục bộ, gửi ngay `TOKEN_ACK{seq}` cho máy gửi, giữ token khoảng `TOKEN_PASS_DELAY` (`0.5s`) để kiểm tra hàng đợi rỗng rồi tăng `seq + 1` và chuyển cho node kế tiếp còn sống.

Trường hợp này xác nhận kết nối TCP, cấu trúc vòng theo `num` và cơ chế `TOKEN`/`TOKEN_ACK` đang hoạt động ổn định trước khi thử nghiệm sự cố.

### TH2. Một máy mượn/trả

Khi người dùng bấm Mượn hoặc Trả trên một máy (ví dụ `M1` mượn `DEV-02`), yêu cầu được gán một `request_id` duy nhất và đưa vào hàng đợi cục bộ. Khi `M1` nhận Token và đủ 3 điều kiện ghi (§6):

1. Kiểm tra `request_id` chưa có trong `recent_requests` của Token.
2. Kiểm tra điều kiện nghiệp vụ (`DEV-02` đang `AVAILABLE` cho `BORROW`, hoặc đang `BORROWED` bởi đúng `M1` cho `RETURN`).
3. Cập nhật `state` (`BORROW`: `borrowed_by = "M1"`, `loan_id = request_id`; `RETURN`: đọc `loan_id` hiện tại của thiết bị để ghi vào `recent_requests` rồi đặt lại `AVAILABLE`, `borrowed_by = null`, `loan_id = null`), tăng `state_version` thêm 1, thêm kết quả vào `recent_requests` (tối đa 50 phần tử gần nhất), lưu bản sao cục bộ rồi chuyển Token (`seq + 1`).
4. Chỉ báo kết quả (`SUCCESS` hoặc mã lỗi như `ALREADY_BORROWED`, `NOT_BORROWER`, `NOT_FOUND`) cho người dùng khi xác định theo **(a) nhận `TOKEN_ACK`** hoặc **(b) lần sau giữ Token thấy `request_id` trong `recent_requests`**.

Trả thiết bị là một thao tác ghi độc lập nên cũng đi qua quy trình chờ Token tương tự.

### TH3. Tranh chấp đồng thời 1 máy chiếu

Bốn người trên `M1..M4` cùng bấm Mượn `DEV-01` (Máy chiếu Sony #01) gần như cùng lúc:

- **Khi bật Token Ring:** Token tuần tự hóa quyền vào critical section. Máy nào nhận Token trước (giả sử `M1`) kiểm tra `DEV-01` đang `AVAILABLE` nên ghi nhận `SUCCESS` và chuyển trạng thái sang `BORROWED`. Khi Token lần lượt đi qua `M2`, `M3`, `M4`, các yêu cầu còn lại đều thấy `DEV-01` đã bị mượn nên trả về `ALREADY_BORROWED`.
- **Khi tắt Token Ring (chế độ không an toàn `unsafe`):** Chế độ `unsafe` là chế độ mô phỏng riêng của **dashboard** (mỗi node đọc `state`, chờ `300ms` rồi ghi mà không cần Token), **không thuộc `RingNode`**. Do khoảng trễ đọc–ghi không được bảo vệ, nhiều máy có thể cùng đọc thấy `AVAILABLE` và cùng ghi đè thành công.

### TH4. Mất token

Kích hoạt bằng nút **"Hủy Token"** (`drop_token()`). Nếu Token biến mất khi đang có yêu cầu chờ, hệ thống cần phục hồi đúng một Token mới ở `epoch` cao hơn mà không tạo ra hai Token cùng tồn tại:

1. Khi quá `TOKEN_TIMEOUT` (`6s`) không thấy Token quay về (hoặc nhận `TOKEN_LOST` hợp lệ), Monitor đặt `new_epoch = promised_epoch + 1`, cập nhật `promised_epoch = new_epoch`, bỏ Token đang giữ (nếu có) và gửi `EPOCH_PROPOSE{new_epoch}` tới mọi node.
2. Node nhận đồng ý khi `new_epoch > promised_epoch`: lưu bền vững `promised_epoch = new_epoch` **trước khi** trả lời, bỏ Token đang giữ (nếu có), đặt `max_seq_seen = -1`, rồi gửi `EPOCH_VOTE{accept: true, state_version, state, recent_requests}` từ bản sao cục bộ. Nếu `new_epoch <= promised_epoch`, trả `EPOCH_VOTE{accept: false, promised_epoch}`.
3. Trong `VOTE_TIMEOUT` (`2s`), nếu có ít nhất `quorum` (`3/4`) phiếu `accept: true` (kể cả Monitor), Monitor sinh đúng một Token mới:
   - `epoch = new_epoch`, `seq = 0`, `holder = monitor = <Monitor>`
   - `state` và `state_version` lấy từ phiếu có `state_version` lớn nhất
   - `recent_requests` gộp từ các phiếu (bỏ trùng `request_id`, giữ tối đa 50 phần tử gần nhất)
4. Nếu không đủ phiếu: **không sinh Token**. Nếu có phiếu `accept: false`, Monitor thử lại **ngay** với `new_epoch = max(promised_epoch nhận được, promised_epoch của mình) + 1`. Nếu không có phiếu từ chối mà vẫn thiếu phiếu (do node mất liên lạc), Monitor chờ chu kỳ `TOKEN_TIMEOUT` tiếp theo.

### TH5. Token cũ trễ mạng

Kích hoạt bằng nút **"Gửi lại Token cũ (Fake Lag)"** (`resend_old_token()`). Node gửi lại bản sao Token cuối cùng thuộc `epoch` cũ cho node kế tiếp.

Khi node nhận kiểm tra thấy `token.epoch < promised_epoch`, nó **hủy ngay Token đó**, không xử lý hàng đợi và phát sự kiện `MESSAGE_DROPPED` với `reason: "stale_epoch"`.

> **Lưu ý phân biệt:** TH5 xử lý Token **khác thế hệ** (`epoch < promised_epoch`). Trường hợp hai bản sao Token trong **cùng một `epoch`** được xử lý bằng `seq <= max_seq_seen` ở TH14.

### TH6. Máy thường sập lúc rảnh

Ví dụ `M3` tắt ứng dụng khi không giữ Token. Các node còn lại không nhận được `HEARTBEAT` từ `M3` quá `NODE_DEAD` (`3s`) nên đánh dấu `M3` đã chết.

- **Bỏ qua node đã chết từ trước:** Khi `M2` chuẩn bị chuyển Token, nó chọn node kế tiếp còn sống theo thứ tự vòng cố định `num`, nên bỏ qua `M3` và chuyển thẳng cho `M4` (`M1 → M2 → M4 → M1`). Do còn `3/4` node `ACTIVE` (`>= quorum`), hệ thống vẫn tiếp tục Mượn/Trả bình thường.
- **Nếu `M3` sập đúng lúc Token đã gửi nhưng chưa có `TOKEN_ACK`:** `M2` **không được** tự chuyển Token cho `M4` (tránh nguy cơ hai Token cùng `epoch` nếu `M3` thực ra đã nhận Token). Thay vào đó, `M2` bỏ Token và gửi `TOKEN_LOST{seq, skipped: "M3"}` cho Monitor để chạy §7 (đổi `epoch`) ngay mà không cần chờ `TOKEN_TIMEOUT`.
- Thiết bị mà người dùng trên `M3` đang mượn trước đó vẫn giữ nguyên trạng thái `BORROWED`, không tự động trả.

### TH7. Máy sập lúc đang giữ token

Kích hoạt bằng chế độ **tự tắt app ngay khi nhận token** (`crash_on_next_token(True)` trên `M3`). Có hai tình huống tùy thời điểm sập:

1. **Sập trước khi gửi `TOKEN_ACK`:** `M2` không nhận `TOKEN_ACK` và thấy `M3` quá `NODE_DEAD` (`3s`) → `M2` bỏ Token và gửi `TOKEN_LOST{seq, skipped: "M3"}` → Monitor chạy phục hồi `epoch` (§7) ngay.
2. **Sập sau khi đã gửi `TOKEN_ACK`:** `M2` đã xóa Token. Token mất cùng `M3`, Monitor phát hiện quá `TOKEN_TIMEOUT` (`6s`) không thấy Token quay về → chạy phục hồi `epoch` (§7).

**Xử lý giao dịch & giới hạn được thừa nhận:**

- Nếu `M3` sập **trước khi** chuyển Token đi (chưa có `TOKEN_ACK` từ `M4`), thao tác trên `M3` có thể bị mất vì người dùng chưa nhận kết quả. Khi `M3` mở lại, UI gửi lại yêu cầu với **cùng `request_id`**.
- Nếu `state` mới đã được lưu trên các node tham gia `EPOCH_VOTE` (hoặc đã có `TOKEN_ACK`), `request_id` đã nằm trong `recent_requests` (tối đa 50 phần tử) nên khi gửi lại sẽ trả về kết quả cũ, **không ghi 2 lần**.

### TH8. Sập máy Monitor

Giả sử `M4` đang là Monitor và bị tắt app. Khi các node còn lại mất `HEARTBEAT` của `M4` quá `NODE_DEAD` (`3s`), chúng chạy **bầu cử vòng** (§8):

1. Node phát hiện mất Monitor trở thành **initiator**, gửi `ELECTION{initiator, ids: [mình]}` cho node kế tiếp còn sống.
2. Mỗi node nhận `ELECTION` gắn `id` của mình vào `ids` rồi chuyển tiếp (bỏ qua node chết).
3. Khi `ELECTION` quay về initiator:
   - Nếu `len(ids) >= quorum` (`>= 3`): initiator chọn node có `num` lớn nhất trong `ids` làm Monitor mới (`M4` sập → `ids` gồm `{M1, M2, M3}` → `M3` làm Monitor) và gửi `COORDINATOR{monitor: "M3", members: ids}` đi quanh vòng.
   - Nếu `len(ids) < quorum`: **không có Monitor**, cả cụm chỉ xem; initiator thử lại sau `ELECTION_TIMEOUT` (`3s`).
4. Nhiều initiator chạy cùng lúc đều thu được cùng `max(ids)` nên vẫn hội tụ về một Monitor duy nhất.
5. **Phục hồi Token:** Monitor mới (`M3`) **chỉ chạy §7** nếu không thấy Token quay về trong `TOKEN_TIMEOUT` (`6s`) (hoặc chạy ngay nếu trước đó có `TOKEN_LOST` với `skipped == Monitor cũ`). Nếu Token cũ vẫn đang luân chuyển bình thường thì `M3` không sinh Token mới.

### TH9. Hai máy sập cùng lúc

Tắt đồng thời 2 app (ví dụ `M2` và `M3`), chỉ còn `M1` và `M4` (`2/4` node sống).

- Do `2 < quorum (3)`, cờ `can_write` chuyển thành `false` (phát `QUORUM_CHANGED`), `check_submit()` trả ngay `NO_QUORUM`, giao diện khóa nút Mượn/Trả và chỉ cho xem dữ liệu cục bộ.
- Vòng kỹ thuật `M1 → M4 → M1` vẫn có thể nối tắt qua `M2`, `M3` nếu Token vẫn còn; nhưng nếu Token mất (hoặc phát `TOKEN_LOST`), `2` phiếu `EPOCH_VOTE` không đủ `quorum` 3 nên **không thể sinh Token mới**.
- Khi bật lại ít nhất 1 máy (`M2` hoặc `M3`), máy đó gửi `JOIN_REQUEST`, nhận `STATE_SYNC` và chuyển `ACTIVE`. Khi có đủ `3/4` node `ACTIVE`, `can_write` trở lại `true` và hệ thống mở ghi bình thường.

### TH10. Máy khởi động lại, vào lại vòng

Khi một node (ví dụ `M3`) khởi động lại sau khi tắt:

1. Node nạp dữ liệu đã lưu từ SQLite (`promised_epoch`, `state`, `state_version`...) và bắt đầu ở trạng thái **`SYNCING`**, gửi `JOIN_REQUEST` tới mọi peer (gửi lại mỗi `ELECTION_TIMEOUT` = `3s` nếu chưa nhận được phản hồi).
2. **Chỉ Monitor đang `ACTIVE`** trả lời bằng `STATE_SYNC{epoch, monitor, members, state_version, state, recent_requests}` (các peer khác bỏ qua).
3. Node nhận `STATE_SYNC` đặt `promised_epoch = max(promised_epoch, epoch)`, `max_seq_seen = -1`, lưu `state`, chuyển sang **`ACTIVE`** và gửi `HEARTBEAT` **ngay lập tức** (không chờ chu kỳ).
4. **Không có bước chèn vào vòng riêng:** Thứ tự vòng đã cố định theo `num`. Khi node đứng trước (`M2`) thấy `HEARTBEAT` `status: ACTIVE` của `M3`, nó tự động chuyển Token cho `M3` ở lượt kế tiếp.

**Khởi động lạnh (cả 4 máy bật lần đầu hoặc cả cụm tắt hết rồi bật lại):**

- Tất cả node khởi động ở `SYNCING` với `monitor = null` nên không có Monitor trả `STATE_SYNC`.
- Sau `ELECTION_TIMEOUT` (`3s`), nếu (a) chưa nhận `STATE_SYNC`, (b) chưa thấy `HEARTBEAT` nào có `monitor != null`, và (c) đếm được ít nhất `quorum` (`3`) node có `HEARTBEAT` ở **mọi trạng thái** (`SYNCING`/`ACTIVE`/`REJOINING`), các node chạy bầu cử vòng (§8).
- Node thắng cử (ví dụ `M4`) chạy §7 **ngay** với `new_epoch = max(promised_epoch của mình, epoch trong heartbeat mới nhất) + 1`, sinh Token đầu tiên (`seq = 0`), rồi gửi `STATE_SYNC` cho mọi node đã bỏ phiếu đồng ý và chuyển tất cả sang `ACTIVE`.

### TH11. Máy treo tạm thời

Kích hoạt bằng nút **"Đóng băng tiến trình 4s"** (`freeze(4)`). Do `4s > NODE_DEAD (3s)`, các máy khác coi node bị đóng băng đã chết và loại khỏi vòng.

Khi tiến trình hết đóng băng và tỉnh lại:

1. Node phát hiện khoảng trống thời gian không nhận `HEARTBEAT` dài hơn `NODE_DEAD` (hoặc khi đang `ACTIVE` mà nhận message có `epoch > promised_epoch`, trừ `EPOCH_PROPOSE`, `EPOCH_VOTE`, `JOIN_REQUEST`, `STATE_SYNC`).
2. Node lập tức chuyển sang trạng thái **`REJOINING`**, **bỏ Token đang giữ** (nếu có) và thực hiện lại luồng `JOIN_REQUEST` → `STATE_SYNC` → `ACTIVE` như TH10.
3. **Xử lý yêu cầu đang chờ trong hàng đợi của node bị treo:**
   - Yêu cầu **chưa ghi** (Token chưa tới lúc treo): trả `NO_QUORUM`, không ghi.
   - Yêu cầu **đã ghi nhưng chưa có `TOKEN_ACK`**: không trả `NO_QUORUM`. Sau khi nhận `STATE_SYNC`, node tra `request_id` trong `recent_requests`: nếu có thì trả kết quả đã ghi theo quy tắc (b) §6; nếu chưa có thì đưa lại vào hàng đợi với cùng `request_id`.

### TH12. Phân mảnh mạng 3-1 và 2-2

Kích hoạt bằng nút **"Cô lập cụm"** (`isolate(peer_ids)`), chặn toàn bộ message **cả chiều vào và chiều ra** giữa hai nhóm. Phân mảnh chỉ dựa vào quy tắc **quorum `3/4`** ở §6, §7, §8 (không có cơ chế phát hiện phân mảnh riêng):

- **Phân mảnh `3–1` (ví dụ `{M1, M2, M3}` và `{M4}`):**
  - Nhóm 3 máy đủ `quorum`: nếu Monitor hoặc Token nằm ở `M4`, nhóm 3 máy bầu Monitor mới (§8), đổi `epoch` sinh Token mới (§7) và tiếp tục Mượn/Trả bình thường.
  - Máy lẻ `{M4}` chỉ có `1/4 < 3`: `can_write = false`, mọi thao tác trả `NO_QUORUM` (kể cả nếu `M4` trước đó là Monitor hoặc đang giữ Token cũ).
- **Phân mảnh `2–2` (ví dụ `{M1, M2}` và `{M3, M4}`):**
  - Cả hai nhóm đều chỉ có `2/4 < 3`: cả hai bên khóa Mượn/Trả (`NO_QUORUM`), chỉ xem, và không bên nào bầu được Monitor mới hay sinh được Token mới.

### TH13. (tùy chọn) Hợp nhất mạng

Kích hoạt bằng thao tác **bỏ cô lập** (`isolate([])`).

- Với phân mảnh `3–1` trước đó: nhóm 3 máy đã tăng `epoch` và có thể đã bầu Monitor mới. Khi kết nối thông suốt trở lại, máy thiểu số đang `ACTIVE` nhận được message (`HEARTBEAT`, `TOKEN`...) mang `epoch > promised_epoch` nên tự động chuyển sang **`REJOINING`**, bỏ Token cũ, gửi `JOIN_REQUEST` và nhận `STATE_SYNC` từ Monitor hiện hành để đồng bộ `state`, `epoch`, `monitor` rồi mới trở lại `ACTIVE`.
- Với phân mảnh `2–2` trước đó: không bên nào được phép ghi trong thời gian chia cắt nên `state` nhất quán; khi đủ `>= 3` node liên lạc lại, hệ thống khôi phục quyền ghi (hoặc bầu Monitor/đổi `epoch` nếu cần).

### TH14. (tùy chọn) Mất token/ACK khi chuyển

Kích hoạt bằng nút **bỏ message ở tầng ứng dụng** (`drop_next("TOKEN")` hoặc `drop_next("TOKEN_ACK")`).

1. Bên gửi chuyển Token với `seq` mới, chuyển sang trạng thái chờ `TOKEN_ACK` (lúc này bên gửi **không còn quyền ghi**).
2. Nếu không có `TOKEN_ACK` sau `ACK_TIMEOUT` (`1s`), bên gửi gửi lại **đúng Token cũ, cùng `seq`**, tối đa `ACK_RETRIES` (`2`) lần.
3. Nếu bản mất là `TOKEN_ACK` (tức bên nhận đã chấp nhận Token trước đó), khi nhận lại Token cùng `seq <= max_seq_seen`, bên nhận **bỏ Token nhưng vẫn gửi lại `TOKEN_ACK{seq}`** để bên gửi kết thúc chờ.
4. Nếu hết `ACK_RETRIES` lần gửi lại mà node kế tiếp vẫn còn `HEARTBEAT` (chưa quá `NODE_DEAD`), bên gửi **không** phát `TOKEN_LOST` và **không** chuyển cho node khác; lưới an toàn cuối là `TOKEN_TIMEOUT` (`6s`) ở Monitor để chạy §7 nếu ACK tiếp tục mất mãi.

## 5. Thứ tự demo và yêu cầu giao diện / log (`docs/SPRINT.md`, `PROTOCOL.md` §12)

### Thứ tự trình diễn 3 hồi (~15 phút theo `docs/SPRINT.md`)

1. **Hồi 1 — Vận hành bình thường:** `TH1 → TH2 → TH3`
2. **Hồi 2 — Sự cố:** `TH4 → TH5 → TH6 → TH7 → TH9`
3. **Hồi 3 — Hồi phục và phân mảnh:** `TH8 → TH10 → TH11 → TH12`
4. **Tùy chọn (nếu còn giờ):** `TH13`, `TH14`

Trước mỗi tình huống độc lập, khôi phục đủ 4 node `ACTIVE`, mạng thông suốt và dữ liệu mẫu nhất quán (`DEV-01..DEV-03`). Chỉ giữ trạng thái lỗi trước đó khi diễn theo chuỗi liên hoàn (`TH6 → TH10` hoặc `TH12 → TH13`).

### Thông tin giao diện và nhật ký (theo thuật ngữ `PROTOCOL.md`)

- **Thanh trạng thái trên mỗi máy:**
  ```text
  Monitor: M4 | Epoch: 4 | Giữ Token: M2
  Node sống: M1, M2, M3, M4 (4/4) | Quorum: 3 | Quyền ghi: ĐƯỢC PHÉP (can_write=true)
  Vòng cố định: M1 → M2 → M3 → M4 → M1
  ```
- **Trạng thái thành viên:** Chỉ hiển thị `SYNCING`, `ACTIVE`, `REJOINING` (tách riêng nhãn vai trò `Monitor` và `holder`).
- **Trạng thái yêu cầu:** Hiển thị `request_id`, thiết bị (`DEV-01..DEV-03`), hành động (`BORROW`/`RETURN`) và kết quả (`SUCCESS`, `ALREADY_BORROWED`, `NOT_BORROWER`, `NOT_FOUND`, `NO_QUORUM`).
- **Nhật ký sự kiện (`on_event`):** Ghi nhận các sự kiện chuẩn `MESSAGE_SENT`, `MESSAGE_RECEIVED`, `MESSAGE_DROPPED` (kèm `reason` như `stale_epoch`, `isolated`, `frozen`, `drop_next`), `TOKEN`, `STATE_CHANGED`, `ROLE_CHANGED`, `QUORUM_CHANGED`, `REQUEST_DONE` cùng các trường `epoch`, `seq`, `request_id`.
