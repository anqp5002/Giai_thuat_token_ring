# Thiết kế đề xuất: Cơ sở dữ liệu kho thiết bị dùng chung

> Tài liệu phục vụ họp nhóm cho phần database. Cập nhật theo `docs/PROTOCOL.md` trên nhánh `origin/docs/protocol` (0ffb627); phần storage đã được triển khai để nhóm review.

## 1. Phạm vi và phương án lưu

Cơ sở dữ liệu lưu danh mục thiết bị, trạng thái mượn hiện tại và thông tin cần thiết để nhận diện phiên bản dữ liệu. Theo README, hệ thống có bốn node và không dùng một file database chung trên mạng. Đề xuất mỗi node lưu một bản sao cục bộ, sử dụng SQLite; tên file mặc định là `inventory.db`.

Bốn file cùng tên trên bốn máy vẫn là **bốn file riêng**. Mỗi file chứa bản sao của cùng một kho về mặt logic và có thể tạm thời cũ hơn bản sao khác. Mỗi tiến trình phải được cấu hình một đường dẫn database riêng.

```mermaid
flowchart LR
    subgraph A["Máy 1"]
        DB1[("inventory.db<br/>Bản sao 1")]
    end
    subgraph B["Máy 2"]
        DB2[("inventory.db<br/>Bản sao 2")]
    end
    subgraph C["Máy 3"]
        DB3[("inventory.db<br/>Bản sao 3")]
    end
    subgraph D["Máy 4"]
        DB4[("inventory.db<br/>Bản sao 4")]
    end
```

Sơ đồ chỉ mô tả **vị trí lưu**, không mô tả quá trình truyền hoặc đồng bộ dữ liệu. Nội dung và thứ tự lưu để hỗ trợ khôi phục cần được thống nhất với thành viên phụ trách thuật toán.

## 2. Các nhóm dữ liệu đề xuất

```mermaid
erDiagram
    DEVICES {
        TEXT device_id PK "Ma thiet bi"
        TEXT name "Ten hien thi"
        TEXT status "AVAILABLE hoac BORROWED"
        TEXT borrowed_by "Node muon hoac NULL"
        TEXT active_loan_id "Ma luot muon hoac NULL"
        INTEGER last_change_version "Co the NULL neu khong xac dinh"
    }
    STATE_METADATA {
        INTEGER id PK "Dong thong tin chung"
        TEXT cluster_id "Ma cum"
        INTEGER state_version "Phien ban state cuc bo"
        TEXT state_hash "Ma kiem tra noi dung state"
    }
    REQUEST_RESULTS {
        INTEGER ordinal PK "Thu tu luu cuc bo"
        TEXT request_id UK "Ma yeu cau duy nhat"
        TEXT node_id "Node gui"
        TEXT requested_device_id "Ma thiet bi duoc yeu cau"
        TEXT action "BORROW hoac RETURN"
        TEXT request_payload "Noi dung de doi chieu khi gui lai"
        TEXT result "Ket qua da biet"
        INTEGER state_version "Phien ban lien quan neu co"
        TEXT loan_id "Ma luot muon neu co"
    }
    PROTOCOL_STATE {
        INTEGER id PK "Mot dong"
        INTEGER current_epoch "Promised epoch"
        TEXT monitor_id "Monitor hoac NULL"
        INTEGER last_seq "Seq gan nhat"
    }
    DEVICES o|--o{ REQUEST_RESULTS : "lien quan ve mat logic"
```

`PK` là khóa chính; `NULL` nghĩa là không có giá trị. Đường nối cho biết quan hệ về ý nghĩa dữ liệu, không áp đặt khóa ngoại: `requested_device_id` có thể là mã không tồn tại khi cần lưu kết quả `NOT_FOUND`. `STATE_METADATA` chứa thông tin chung của toàn bộ kho nên không liên kết với một thiết bị riêng.

README r1 và protocol dùng `borrowed_by` trong state. Bảng `devices` dùng cùng tên cột và lưu ID node `M1` đến `M4`.

`protocol_state` lưu một dòng: `current_epoch` là `promised_epoch`, `monitor_id` có thể NULL và `last_seq` khởi tạo -1. Giá trị epoch đã hứa phải được lưu bền vững trước khi gửi phiếu. Đây không phải đặc tả đầy đủ của cơ chế phục hồi.

## 3. Bảng `devices` — trạng thái thiết bị hiện tại

Mỗi dòng đại diện cho một thiết bị vật lý cụ thể. Hai bộ Arduino cùng loại vẫn có hai mã khác nhau.

| Trường | Kiểu đề xuất | Ý nghĩa và lý do sử dụng |
|---|---|---|
| `device_id` | TEXT, khóa chính | Mã ổn định và duy nhất, ví dụ `DEV-01`; phân biệt thiết bị ngay cả khi tên trùng hoặc thay đổi. |
| `name` | TEXT, bắt buộc | Tên thiết bị để nhận biết, ví dụ `Máy chiếu Sony #01`. |
| `status` | TEXT, bắt buộc | Trạng thái hiện tại: `AVAILABLE` hoặc `BORROWED`. |
| `borrowed_by` | TEXT hoặc NULL | Định danh bên đang mượn; đề xuất dùng `node_id` cho demo, `NULL` khi chưa có người mượn. |
| `active_loan_id` | TEXT hoặc NULL | Mã lượt mượn hiện tại, giúp phân biệt các lần mượn khác nhau của cùng thiết bị. |
| `last_change_version` | INTEGER hoặc NULL | Phiên bản thay đổi gần nhất nếu xác định được; NULL khi thiếu lịch sử để suy ra chính xác. |

Ràng buộc dữ liệu đề xuất:

- `device_id` không rỗng, không trùng; `name` không rỗng.
- `status` chỉ nhận `AVAILABLE` hoặc `BORROWED`.
- `AVAILABLE` đi cùng `borrowed_by = NULL` và `active_loan_id = NULL`.
- `BORROWED` đi cùng `borrowed_by` và `active_loan_id` đều khác `NULL`.
- `last_change_version` nếu biết thì không âm và không vượt phiên bản kho tương ứng. Token không mang trường này: nếu node bỏ lỡ các phiên bản, không thể suy ra chính xác, kể cả khi giá trị hiện tại trông giống bản cũ; lưu NULL thay vì đoán.

Bảng lưu trạng thái hiện tại; không mặc định lưu đầy đủ lịch sử mượn/trả. Nếu nhóm cần lịch sử nghiệp vụ đầy đủ thì thiết kế thêm bảng riêng sau khi xác định yêu cầu.

### Dữ liệu khởi tạo

| device_id | name | status | borrowed_by | active_loan_id | last_change_version |
|---|---|---|---|---|---:|
| DEV-01 | Máy chiếu Sony #01 | AVAILABLE | NULL | NULL | 0 |
| DEV-02 | Kit Arduino #02 | AVAILABLE | NULL | NULL | 0 |
| DEV-03 | Kit Arduino #03 | AVAILABLE | NULL | NULL | 0 |

### Ví dụ một trạng thái sau khi đã xác nhận

| device_id | name | status | borrowed_by | active_loan_id | last_change_version |
|---|---|---|---|---|---:|
| DEV-01 | Máy chiếu Sony #01 | BORROWED | M2 | req-001 | 1 |
| DEV-02 | Kit Arduino #02 | AVAILABLE | NULL | NULL | 0 |
| DEV-03 | Kit Arduino #03 | AVAILABLE | NULL | NULL | 0 |

Đây là ảnh chụp minh họa một bản sao có phiên bản 1, không khẳng định mọi node đã cập nhật tại cùng thời điểm.

## 4. Bảng `state_metadata` — thông tin chung của kho

Đề xuất lưu một dòng metadata cho bản sao cục bộ:

| Trường | Kiểu đề xuất | Ý nghĩa |
|---|---|---|
| `id` | INTEGER, khóa chính | Định danh dòng metadata; có thể cố định bằng 1 khi chỉ có một kho. |
| `cluster_id` | TEXT, bắt buộc | Mã cụm, giúp phân biệt dữ liệu của các cấu hình chạy khác nhau. |
| `state_version` | INTEGER, bắt buộc | Phiên bản state mà bản sao cục bộ đang lưu. Khởi tạo bằng 0. Theo protocol, state có thể được lưu trước khi nhận TOKEN_ACK; không được mặc định đây là kết quả đã thông báo thành công. |
| `state_hash` | TEXT, bắt buộc | Giá trị hash của state đã chuẩn hóa, giúp phát hiện nội dung không khớp. |

Ví dụ: `id = 1`, `cluster_id = lab-demo-01`, `state_version = 1`, `state_hash = sha256:...`. Theo protocol, hash là `"sha256:" + sha256(json.dumps(state, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()`; giữ mặc định `ensure_ascii=True` của Python. Hash chỉ hỗ trợ kiểm tra nội dung, không chứng minh state đã được xác nhận.

`state_version` dùng cùng tên trong SQLite và protocol.

## 5. Bảng `request_results` — kết quả yêu cầu đã biết

Bảng này hỗ trợ lưu kết quả theo mã yêu cầu, để có thể đối chiếu khi cùng một yêu cầu được gửi lại. Đây không tự động là bảng lịch sử mượn/trả đầy đủ.

| Trường | Kiểu đề xuất | Ý nghĩa |
|---|---|---|
| `ordinal` | INTEGER, khóa chính | Thứ tự lưu cục bộ để lấy các kết quả gần nhất. |
| `request_id` | TEXT, duy nhất | Mã yêu cầu, không được để trống. |
| `node_id` | TEXT, bắt buộc | ID node tạo yêu cầu, không được để trống. |
| `requested_device_id` | TEXT, bắt buộc | Mã thiết bị được yêu cầu, không được để trống. Cho phép mã không tồn tại khi lưu `NOT_FOUND`. |
| `action` | TEXT, bắt buộc | `BORROW` hoặc `RETURN`. |
| `request_payload` | TEXT hoặc NULL | Chỉ lưu tại node tạo yêu cầu; có thể NULL đối với yêu cầu từ node khác. Nội dung ở dạng chuẩn hóa để nhận diện trường hợp cùng ID nhưng nội dung khác; định dạng cụ thể cần thống nhất. |
| `result` | TEXT, bắt buộc | Các mã trong protocol là `SUCCESS`, `ALREADY_BORROWED`, `NOT_BORROWER`, `NOT_FOUND`, `NO_QUORUM`. |
| `state_version` | INTEGER hoặc NULL | Phiên bản liên quan nếu biết, phải là số nguyên không âm. Lưu `NULL` khi kết quả không có phiên bản, ví dụ yêu cầu bị từ chối hoặc bản ghi chỉ nhận qua `recent_requests`. |
| `loan_id` | TEXT hoặc NULL | `BORROW` thành công lưu `request_id` của yêu cầu mượn. `RETURN` thành công lưu mã lượt mượn vừa kết thúc. Kết quả lỗi lưu `NULL`. |

Ví dụ:

| request_id | node_id | requested_device_id | action | result | state_version | loan_id |
|---|---|---|---|---|---:|---|
| req-001 | M2 | DEV-01 | BORROW | SUCCESS | 1 | req-001 |
| req-002 | M3 | DEV-01 | BORROW | ALREADY_BORROWED | NULL | NULL |

Bảng ví dụ rút gọn không hiển thị `request_payload`. `load()` trả tối đa 50 kết quả gần nhất để bên gọi dựng danh sách `recent_requests` theo protocol.

## 6. Cách lưu cục bộ và tính nhất quán của database

- Mỗi node có một file SQLite riêng; không cho các máy cùng mở một file qua thư mục mạng như một database dùng chung.
- Khi lưu một snapshot, `save_state()` ghi `devices`, `state_metadata` và `protocol_state` trong một transaction SQLite cục bộ. `save_request()` lưu kết quả bằng một lời gọi riêng.
- Storage chặn ghi lùi `state_version` cho token cùng epoch khi `seq >= 0`. Token thường phải truyền `seq` thật. `seq=-1` đánh dấu việc đặt lại sequence khi lưu thông tin epoch hoặc áp dụng `STATE_SYNC` đã được `RingNode` xác thực. Với `seq=-1`, Storage bỏ qua kiểm tra ghi lùi version và vẫn kiểm tra `promised_epoch` không giảm. `RingNode` chịu trách nhiệm xác thực thông điệp trước khi lưu.
- Dữ liệu đã xác nhận, dữ liệu chờ xác nhận và metadata phục hồi cần được phân biệt theo giao thức thực tế. Không ghi đè bản sao đã xác nhận chỉ dựa trên một số version lớn hơn.
- Bản sao trên node khởi động lại có thể cũ. Cách kiểm tra và đồng bộ là phần phụ thuộc thiết kế hệ thống, không được xác định chỉ bằng schema database.

## 7. Phạm vi và nghiệm thu Storage Sprint 1

**Phạm vi đã xác định theo protocol**

- Mỗi node dùng đường dẫn SQLite riêng và nạp cùng ba thiết bị ở version 0 khi chưa có snapshot.
- `borrowed_by` là ID node. Storage lưu state hiện tại, kết quả yêu cầu và metadata giao thức trong bốn bảng mô tả ở trên.
- Tích hợp `TOKEN`, `STATE_SYNC` và kiểm tra việc gửi lại yêu cầu qua `RingNode` cần chạy cùng lõi giao thức của nhóm. Cách truyền `loan_id` cho lượt trả được ghi ở mục 8 để đối chiếu khi ghép.

Chạy `python -B -m unittest discover -s . -v` từ thư mục gốc để kiểm tra các tiêu chí sau.

- Bốn file khởi tạo riêng có cùng ba thiết bị và cùng dữ liệu ban đầu.
- Schema từ chối mã trùng, trạng thái không hợp lệ và tổ hợp `status`/người mượn/loan ID sai ràng buộc.
- Đọc và ghi lại bản sao vẫn giữ đúng dữ liệu sau khi đóng rồi mở database.
- Transaction thất bại không để lại một phần cập nhật dở dang.
- Tra cứu được `request_id` đã lưu; cùng ID với nội dung khác được nhận diện là không khớp.
- `save_request()` từ chối ID rỗng và version sai kiểu hoặc âm, đồng thời cho phép `NULL` khi chưa có phiên bản.
- Tính hash theo cùng quy tắc cho cùng nội dung và phát hiện nội dung khác nhau.

## 8. Hợp đồng storage và giới hạn cần nhóm chốt

- `Storage(db_path="inventory.db", cluster_id="lab-demo-01")`: mỗi node dùng đường dẫn riêng; `load()` trả `state`, `state_version`, `promised_epoch`, `monitor`, `last_seq`, `request_results` (tối đa 50 bản gần nhất). `close()` đóng kết nối. Mỗi instance dùng trong luồng tạo nó. Để tạo `recent_requests` truyền trên mạng, chỉ lấy sáu trường `request_id`, `node_id`, `device_id`, `action`, `result`, `loan_id` từ các kết quả; không gửi `request_payload`.
- `save_state(state, version, epoch, monitor, seq)` lưu state, hash và protocol state trong một transaction cục bộ. State có chính xác các trường `status`, `borrowed_by`, `loan_id`; `active_loan_id` được sao chép từ `loan_id`. Epoch đã hứa không được giảm.
- `save_request(request_id, node_id, device_id, action, result, state_version, request_payload=None, *, loan_id=None)` lưu kết quả. `request_payload` có thể `NULL`. Với `RETURN` thành công, bên gọi lấy `state[device_id]["loan_id"]` trước khi xóa lượt mượn khỏi state và truyền qua `loan_id=`. Storage báo `ValueError` nếu thiếu mã. Ví dụ, yêu cầu trả `req-002` kết thúc lượt mượn `req-001` thì gọi `save_request("req-002", "M2", "DEV-01", "RETURN", "SUCCESS", 2, loan_id="req-001")`. Chữ ký này bổ sung tham số còn thiếu trong mục 12 của protocol.
- **Điểm cần phối hợp:** protocol chưa định nghĩa thao tác lưu state và toàn bộ `recent_requests` cùng một transaction. Hai lời gọi lưu tách biệt có thể bị gián đoạn giữa chừng; chưa tuyên bố phục hồi an toàn cho trường hợp đó. Đồng thời cần thống nhất cách chọn và chuyển 50 kết quả trong token và cách đồng bộ kết quả bị quên.
