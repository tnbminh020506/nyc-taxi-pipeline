# Thiết kế và giao việc pipeline taxi NYC

Cập nhật 18/11/2026. Đây là đặc tả triển khai; Python/SQL hiện là khung TODO, chưa phải hệ thống đã chạy. Đọc [bản đồ công việc](README.md) và [hợp đồng dữ liệu](contracts.md). Mục 4.1–4.2 do cả nhóm tự thực hiện; lần cập nhật này không triển khai test/demo toàn tuyến.

## 1. Luồng tổng thể

Có **ba batch**, chạy mỗi 15 phút, và **ba stream**. Request đo nhu cầu; trip đo lượt điều phối/đón; trả khách đếm theo request. Không gọi số trip là số xe phân biệt, không quản lý đội xe/vehicle_id trong phạm vi này.

![Kiến trúc tổng quan NYC Taxi Pipeline V2](architecture-v2.png)

```mermaid
%%{init: {"theme": "base", "themeVariables": {"background": "#ffffff", "primaryTextColor": "#0f172a", "secondaryTextColor": "#1e293b", "tertiaryTextColor": "#1e293b", "lineColor": "#475569", "edgeLabelBackground": "#ffffff", "fontFamily": "Segoe UI, Inter, Arial, sans-serif"}, "themeCSS": ".nodeLabel, .cluster-label { font-weight: 600; } .edgeLabel { font-size: 12px; font-weight: 600; }"}}%%
flowchart LR
    subgraph SOURCES["NGUỒN DỮ LIỆU"]
        direction TB
        NYC["NYC Yellow Taxi<br/>Trip lịch sử đầy đủ"]
        ZONES["Taxi Zone Lookup<br/>Danh mục & ranh giới GeoJSON"]
        LIVE_SRC["Sự kiện thực tế (Live)<br/>App khách & GPS tài xế"]
    end

    subgraph INGESTION["1. DATA INGESTION · Kafka 16–32 Partitions"]
        direction TB
        FETCH["1.1 · Thu thập dữ liệu<br/>Theo kỳ history / replay"]
        STORE["1.2 · Chuẩn hóa & công bố HDFS<br/>Raw · Parquet · lookup · manifest"]
        REPLAY["1.3 · Replay nguồn<br/>Phát lô ride_requested theo clock"]
        subgraph KTOPICS["1.4 · Kafka Cluster (3+1 Topics)"]
            direction TB
            KAFKA_RAW["1) raw: taxi.raw.v1<br/>request · pickup · dropoff"]
            KAFKA_ACC["2) accepted: taxi.accepted.v1<br/>Sự kiện sạch sau Admission"]
            KAFKA_STATE["3) state: taxi.dispatch.v1<br/>request_state · dispatch_committed"]
        end
        subgraph SIM["BỘ GIẢ LẬP VÒNG KÍN (CHỈ BẬT KHI DEMO)"]
            direction TB
            PICKUP["Bộ phát đón khách (Batch/CDC)<br/>Đọc dispatch_committed → pickup"]
            DROPOFF["Simulator trả khách (Timing Wheel RAM)<br/>Hẹn due_at trên RAM · 0 DB Poll"]
        end
        ARCHIVE["Archive consumer độc lập<br/>Tách khỏi Spark · gom lô 5000"]
        EVENTS["HDFS lịch sử sự kiện<br/>Immutable Snapshot · coverage · receipt"]
    end

    subgraph PROCESSING["2. DATA PROCESSING · Spark Distributed + H3 RAM"]
        direction TB
        subgraph STREAM["NHÁNH STREAM · Spark Structured Streaming (5–15s) + Matching RAM"]
            direction TB
            ADMIT["Spark #1 · Admission<br/>Chuẩn hóa · khử trùng · watermark<br/>Re-key & đẩy ra accepted topic"]
            S1["Spark #2 · Stream 1: Nhu cầu & Cảnh báo<br/>Phân vùng zone_id · Baseline 15p + Spike 15s<br/>Đầu mối Alert duy nhất lên taxi-alerts"]
            S2["Spark #3 · Stream 2: Lưu lượng & Vòng đời<br/>Phân vùng trip_id · 0 DB Queue · cô lập Kafka<br/>Gom 1 phút & 4 chỉ số vòng đời 15p"]
            LIVE["Serving view · 60 phút gần nhất<br/>Rolling [t−60m, t) · Evict > 60p<br/>Phục hồi theo as_of từ 3B"]
            S3["Stream 3 · Matching Engine (H3 RAM 500m)<br/>Lưới H3 res-9 + Haversine CPU · 0 PostGIS<br/>Đồng bộ trạng thái qua topic state"]
        end
        subgraph BATCH["NHÁNH BATCH · Chu kỳ 15 phút (Độc lập với Stream)"]
            direction TB
            INPUT["Đọc snapshot đầu vào<br/>Immutable HDFS · cùng cutoff"]
            B1["Batch 1 · Baseline nhu cầu<br/>all_days & same_weekday"]
            B2["Batch 2 · Gradient trong ngày<br/>K khung 15p liên tiếp đã chốt"]
            B3["Batch 3 · Lượt đón TB ngày<br/>Chỉ tính khung có P > 0"]
            SUMMARY["Tổng hợp cuối · Publication Barrier<br/>5 số đếm 15p · công bố nguyên tử"]
        end
    end

    USER["API / Client người dùng<br/>Consent · gia hạn · từ chối · solo"]
    DISPATCH["Dịch vụ Điều phối (Single-Writer)<br/>Gộp Intake + HTTP API · optimistic lock<br/>Đầu mối DUY NHẤT ghi Kho 3A"]

    subgraph OLAP["3B. KHO PHÂN TÍCH & SERVING · OLAP (PostGIS · analytics:5433)"]
        direction TB
        LOOKUP["Bảng tra khu vực (taxi_zones)<br/>PostGIS Lookup · tên vùng · hình học"]
        MINUTES["Lịch sử số đếm theo phút<br/>stream_minute_counts · giữ toàn bộ lịch sử"]
        STREAMVIEW["Stream view · Cửa sổ 15 phút<br/>stream_window_counts · 2 writer S1 + S2"]
        BATCHVIEW["Batch view & kết quả thống kê<br/>batch_runs · baselines · gradients · counts"]
    end

    subgraph OLTP["3A. KHO ĐIỀU PHỐI VẬN HÀNH · OLTP (0 PostGIS · Thuần B-Tree · postgres:5432)"]
        direction TB
        OPS["Quyết định điều phối gọn (~150B)<br/>IDs · zone · lat/lon FLOAT8 · version<br/>0 PostGIS · 0 GiST · 0 DB Queue"]
        OUTBOX["Batch Outbox / CDC & Idempotency<br/>dispatch_state_outbox · lô 500–1000"]
        RECEIPTS["Archive Receipts & Retention 3A<br/>Chỉ dọn OLTP đã kết thúc · không chạm 3B"]
    end

    ALERT["Kafka taxi-alerts<br/>Baseline 15p + Spike 15s (từ S1)"]
    DASH["Dashboard quản trị<br/>Rolling 60p · xu hướng · lịch sử"]
    AUDIT["Đối soát batch–stream<br/>FULL OUTER JOIN độc lập cùng snapshot"]

    %% 0..2 Sources (Slate)
    NYC -->|"Trip lịch sử"| FETCH
    ZONES -->|"Lookup & ranh giới"| FETCH
    LIVE_SRC -.->|"Live: gửi thẳng 3 sự kiện"| KAFKA_RAW

    %% 3..14 Ingestion & Kafka (Teal)
    FETCH --> STORE
    STORE -->|"replay ready"| REPLAY
    REPLAY -->|"ride_requested"| KAFKA_RAW
    STORE -->|"lookup ready"| LOOKUP
    STORE -->|"history ready: baseline"| INPUT
    KAFKA_RAW -->|"Consumer archive độc lập"| ARCHIVE
    ARCHIVE -->|"Ghi JSONL bền vững"| EVENTS
    EVENTS -->|"Immutable snapshot"| INPUT
    KAFKA_STATE -->|"Lô dispatch_committed"| PICKUP
    PICKUP -->|"pickup_completed"| KAFKA_RAW
    KAFKA_RAW -->|"pickup acked (0 DB Poll)"| DROPOFF
    DROPOFF -->|"dropoff_completed"| KAFKA_RAW

    %% 15..24 Spark Stream S1, S2 & Serving 60m (Amber)
    KAFKA_RAW -->|"Đọc song song 16–32p"| ADMIT
    ADMIT -->|"Sự kiện sạch (re-key)"| KAFKA_ACC
    KAFKA_ACC -->|"Checkpoint độc lập S1"| S1
    KAFKA_ACC -->|"Checkpoint độc lập S2"| S2
    S1 -->|"Baseline 15p + Spike 15s (ID ổn định)"| ALERT
    S1 -->|"Batch upsert cột S1 + snapshot"| STREAMVIEW
    S2 -->|"Batch upsert cột vòng đời S2"| STREAMVIEW
    S2 -->|"Batch upsert tổng phút"| MINUTES
    S2 -->|"Cập nhật rolling 60p"| LIVE
    LIVE -->|"View rolling 60p hiện tại"| DASH

    %% 25..32 Spark Batch 15m (Green)
    INPUT --> B1
    INPUT --> B2
    INPUT --> B3
    B1 --> SUMMARY
    B2 --> SUMMARY
    B3 --> SUMMARY
    INPUT -->|"Đầu vào đếm độc lập"| SUMMARY
    SUMMARY -->|"Công bố nguyên tử sau đủ 3 batch"| BATCHVIEW

    %% 33..40 OLTP, H3 RAM Matching & Single-Writer (Blue)
    KAFKA_ACC -->|"Intake sự kiện sạch"| DISPATCH
    KAFKA_STATE -->|"Đồng bộ trạng thái waiting / xóa RAM"| S3
    S3 -->|"Đề xuất cặp 500m (POST /reserve)"| DISPATCH
    USER -->|"Consent · gia hạn · solo"| DISPATCH
    DISPATCH -->|"Phản hồi trạng thái / trip"| USER
    DISPATCH -->|"Single-Writer ghi metadata gọn"| OPS
    OPS -->|"Cùng transaction"| OUTBOX
    OUTBOX -->|"Đẩy lô 500–1000 (<=100ms)"| KAFKA_STATE

    %% 41..47 OLAP Serving, Retention & Reconciliation (Purple)
    EVENTS -->|"Receipt committed → mở khóa dọn 3A"| RECEIPTS
    RECEIPTS -->|"Chỉ dọn OLTP đủ điều kiện"| OPS
    BATCHVIEW -->|"Thống kê / TB ngày"| DASH
    MINUTES -->|"Lịch sử phút"| DASH
    BATCHVIEW -->|"Batch đã công bố"| AUDIT
    STREAMVIEW -->|"Stream đã chốt"| AUDIT
    EVENTS -->|"Snapshot / cutoff đối chứng"| AUDIT

    %% 48..50 Reference / Rebuild Reads (Dashed)
    BATCHVIEW -.->|"Đọc baseline & gradient"| S1
    MINUTES -.->|"Dựng lại view theo as_of"| LIVE
    LOOKUP -.->|"Tra tên vùng & ranh giới"| DASH

    %% Bright, crisp, non-washed-out class definitions
    classDef source fill:#e2e8f0,stroke:#475569,stroke-width:2px,color:#0f172a
    classDef ingest fill:#ccfbf1,stroke:#0d9488,stroke-width:2px,color:#134e4a
    classDef kafka fill:#99f6e4,stroke:#0f766e,stroke-width:2.5px,color:#0f172a
    classDef stream fill:#fde68a,stroke:#d97706,stroke-width:2px,color:#78350f
    classDef batch fill:#bbf7d0,stroke:#16a34a,stroke-width:2px,color:#14532d
    classDef oltp fill:#bfdbfe,stroke:#2563eb,stroke-width:2px,color:#1e3a8a
    classDef olap fill:#e9d5ff,stroke:#7c3aed,stroke-width:2px,color:#4c1d95
    classDef external fill:#f1f5f9,stroke:#334155,stroke-width:2px,color:#0f172a
    classDef alertNode fill:#fcd34d,stroke:#b45309,stroke-width:2.5px,color:#78350f

    class NYC,ZONES,LIVE_SRC source
    class FETCH,STORE,REPLAY,PICKUP,DROPOFF,ARCHIVE,EVENTS ingest
    class KAFKA_RAW,KAFKA_ACC,KAFKA_STATE kafka
    class ADMIT,S1,S2,LIVE stream
    class INPUT,B1,B2,B3,SUMMARY batch
    class S3,DISPATCH,OPS,OUTBOX,RECEIPTS oltp
    class LOOKUP,MINUTES,STREAMVIEW,BATCHVIEW olap
    class USER,DASH,AUDIT external
    class ALERT alertNode

    %% Subgraph containers (bright tint, solid crisp borders)
    style SOURCES fill:#f8fafc,stroke:#64748b,stroke-width:2px,color:#0f172a
    style INGESTION fill:#f0fdfa,stroke:#0d9488,stroke-width:2px,color:#115e59
    style KTOPICS fill:#ccfbf1,stroke:#0f766e,stroke-width:2px,color:#0f172a
    style SIM fill:#ffffff,stroke:#0d9488,stroke-width:1.8px,stroke-dasharray:5 4,color:#115e59
    style PROCESSING fill:#f8fafc,stroke:#475569,stroke-width:2px,color:#0f172a
    style STREAM fill:#fffbeb,stroke:#d97706,stroke-width:2px,color:#92400e
    style BATCH fill:#f0fdf4,stroke:#16a34a,stroke-width:2px,color:#166534
    style OLAP fill:#faf5ff,stroke:#7c3aed,stroke-width:2.2px,color:#5b21b6
    style OLTP fill:#eff6ff,stroke:#2563eb,stroke-width:2.2px,color:#1e40af

    %% Colored link styles per flow
    linkStyle 0,1,2 stroke:#475569,stroke-width:2px
    linkStyle 3,4,5,6,7,8,9,10,11,12,13,14 stroke:#0d9488,stroke-width:2px
    linkStyle 15,16,17,18,19,20,21,22,23,24 stroke:#d97706,stroke-width:2.2px
    linkStyle 25,26,27,28,29,30,31,32 stroke:#16a34a,stroke-width:2px
    linkStyle 33,34,35,36,37,38,39,40 stroke:#2563eb,stroke-width:2.2px
    linkStyle 41,42,43,44,45,46,47 stroke:#7c3aed,stroke-width:2px
    linkStyle 48,49,50 stroke:#64748b,stroke-width:2px,stroke-dasharray:6 4
```

**Quy ước mũi tên & màu sơ đồ (V2):**
- **Xám đậm (`#475569`):** Nguồn dữ liệu đầu vào.
- **Xanh ngọc (`#0d9488`):** Nhánh Ingestion, Kafka 3+1 topics (`raw`, `accepted`, `state`, + `alerts`), cụm giả lập vòng kín (chỉ bật khi Demo, 0 DB Poll) và Archive độc lập.
- **Vàng cam (`#d97706`):** Nhánh Spark Structured Streaming (`Admission` → `accepted` → `S1` phát **cả Baseline 15p lẫn Spike 15s** lên `taxi-alerts`, `S2` đếm lưu lượng/vòng đời + cập nhật `Serving view 60p`, cô lập hoàn toàn khỏi Kafka alerts).
- **Xanh lá (`#16a34a`):** Nhánh Spark Batch chu kỳ 15 phút và Publication Barrier công bố nguyên tử.
- **Xanh dương (`#2563eb`):** Nhánh Điều phối nóng — `Stream 3 (H3 RAM 500m, 0 PostGIS)`, `Dịch vụ Điều phối (Single-Writer)` và **Kho 3A OLTP** thuần B-Tree (`0 PostGIS`), Batch Outbox & Retention 3A.
- **Tím (`#7c3aed`):** **Kho 3B OLAP** (tách vật lý khỏi 3A), phục vụ Dashboard và Đối soát `FULL OUTER JOIN`.
- **Nét đứt (`#64748b`):** Luồng đọc tham chiếu / dựng lại Serving view 60p theo `as_of`.

**Gom đường vào warehouse:** Stream 1 và Stream 2 gom tại chấm vàng trong pipeline rồi vào stream view bằng một đường; pickup và dropoff gom ack tại chấm xanh lam trong ingestion rồi vào dữ liệu điều phối bằng một đường. Các chấm chỉ gom đường vẽ, không tạo queue/job, không cộng số đếm hay gộp transaction. Các writer vẫn giữ cột/version riêng; ack vẫn theo từng event_id. Không gom các đường có đích khác nhau hoặc gom đường đọc cam với đường ghi.

Ba batch bàn giao riêng cho bộ tổng hợp, chỉ công bố sau khi đủ cả ba. Dashboard và đối soát giữ các đầu vào riêng để thể hiện nguồn. Receipt → retention là dữ liệu nội bộ warehouse nên dùng nét liền tím, không dùng đường đọc ngược cam.

Vòng đời phát sự kiện: điều phối commit trip/outbox/lịch → publisher đọc/claim outbox → phát pickup vào Kafka → Kafka ack → publisher ghi ack vào kho → simulator mới được phát dropoff đến hạn. Ack gửi không đồng nghĩa hoàn tất chuyến: dropoff phải qua Kafka → router → Stream 3 để cập nhật thành viên/trip trong kho. Retention đọc receipt và chỉ dọn khi thỏa toàn bộ điều kiện; bảng receipt không tự thực hiện thao tác dọn. Batch đối chứng đọc HDFS sự kiện thực tế độc lập, không dùng số đếm stream làm đáp án.

Ba batch không bắt buộc chạy nối tiếp nhau. Mỗi nhánh có thể tính số đếm trung gian, nhưng **bước tổng hợp/công bố số liệu cuối đặt sau cả ba nhánh**. Bộ tổng hợp đọc sự kiện/đầu vào trung gian của batch để ra số đếm; không suy ngược số đếm từ baseline hay gradient, không sao chép số đếm stream để tự đối soát với chính nó.

## 2. Ingestion và vòng đời sự kiện — Chính

### Nguồn và replay

history kết thúc trước hoặc tại đầu replay, hai phạm vi không chồng nhau. Lấy đủ pickup/dropoff, mã vùng, định danh dòng; lưu raw, Parquet, lookup và ranh giới vùng trên HDFS rồi mới công bố manifest ready. Phân trang ổn định, retry có giới hạn; tải thiếu không ready. CSV tên vùng không thay được polygon: nếu sinh tọa độ, dùng seed ổn định theo dòng nguồn và điểm nằm trong vùng, ghi rõ mô phỏng.

HDFS không tự đẩy dữ liệu: replay đọc từng trip để tạo một yêu cầu mô phỏng. Giữ điểm đến và thời lượng nguồn; không phát pickup/dropoff chỉ vì đã đọc được trip NYC. Trip đã xảy ra trong NYC là nguồn mô phỏng nhu cầu, không phải trip điều phối mới.

### Ba sự kiện

- `ride_requested`: một request, thời gian đặt và zone đón; dùng cho baseline, gradient và spike.
- `pickup_completed`: một trip bắt đầu phục vụ, gồm các request thành viên; zone đón đầu tiên, picked_up_at. Ghép hai request vẫn chỉ phát một lượt đón.
- `dropoff_completed`: trả xong một request thuộc trip, tại zone trả và completed_at. Ghép hai người có hai sự kiện trả; trip hoàn tất khi người cuối được trả.

Sau chốt trip, ghi pickup outbox trong cùng transaction rồi publisher phát ngay; không chờ thêm thời gian xe đến trong demo. Đã có đồng ý từ phía người dùng, không dựng thêm bước xin lại đồng ý trong nhánh điều phối. Lịch trả từng người lấy trip_started_at + source_duration_seconds của người đó; không lập lịch âm, không tự hoàn tất request đang chờ/hủy. Đây là mô phỏng, chưa tính đường đi vòng.

Kafka fan-out cho stream và archive; archive giữ cả ba loại sự kiện cùng thông tin topic/partition/offset. Journal quyết định ghép/gia hạn/từ chối cũng cần lưu. Chỉ receipt committed sau ghi HDFS bền vững; raw có thể trùng, xử lý phải khử trùng. Clock mô phỏng dùng chung và vẫn tiến khi không có request mới; dùng 1× khi tương tác thủ công.

## 3. Processing — Mạnh

### Quy tắc chung

Event time có múi giờ, ngày nghiệp vụ America/New_York, cửa sổ [start,end). Dùng cửa sổ cố định 15 phút cho đối soát, khoảng 15 giây không chồng nhau cho spike và bucket phút cho dashboard. Nhịp xử lý near real-time 15 giây không đồng nghĩa batch chạy 15 giây. Request hợp lệ về thời gian/vùng vẫn được đếm nếu tọa độ/thời lượng ghép lỗi.

Khử trùng theo event và khóa nghiệp vụ trong [contracts](contracts.md). Chốt sau watermark và xác nhận đủ độ phủ; khung không sự kiện chỉ là 0 khi đủ dữ liệu. Dữ liệu sau chốt ghi cách ly; không âm thầm sửa batch hoặc stream khác chính sách. Restart giữ checkpoint/dedup, baseline snapshot và tiến độ công bố; tách scope/phiên, không cộng lại history qua replay.

### Batch 1 — Hai baseline nhu cầu

Từ history khởi tạo và lịch sử sự kiện đã đủ dữ liệu, lấy số request theo zone–slot. all_days chọn các ngày trước; same_weekday chọn cùng thứ các tuần trước. Chỉ ngày trước ngày áp dụng, không lấy ngày đang xét/tương lai. Mỗi mức = tổng request / số cửa sổ tham chiếu, tính cả khung 0 đủ độ phủ; thiếu mẫu là NULL. Chốt cửa sổ không tự cập nhật baseline bằng SQL.

Ghi kết quả staging kèm scope, loại, slot/thứ, số mẫu, kỳ lịch sử, applies_on, cutoff, batch_version; bộ tổng hợp cuối công bố cặp nguyên tử. Stream mở cửa sổ mới chọn phiên bản phù hợp thời gian mô phỏng.

### Batch 2 — Gradient nhu cầu trong ngày

Dùng K khung 15 phút liên tiếp đã chốt, đủ độ phủ, **trong cùng ngày hiện tại** tại mỗi zone; K mặc định 4, tối thiểu 2. Với số request C_i: g_i = (C_i − C_(i−1)) / 15, đơn vị yêu cầu/phút. K khung cho K−1 gradient, không thay bằng đầu–cuối/hồi quy. Không nối qua khung thiếu hoặc qua ngày trước. Đầu ngày chưa đủ K thì trả trạng thái thiếu; khung 0 đủ độ phủ vẫn hợp lệ. Gradient cung cấp ngữ cảnh cho Stream 1, không tự là điều kiện phát cảnh báo.

### Batch 3 — Trung bình lưu lượng đón trong ngày

P(z,d,w) là số trip đón tại zone z trong khung w của ngày hiện tại d. A gồm các khung từ đầu ngày đến cutoff đã chốt, đủ dữ liệu và P > 0.

**daily_pickup_average = sum(P trong A) / count(A)**

Ví dụ 2, 0, 6, 4 → (2+6+4)/3 = 4 trip/khung có hoạt động. Không tính trung bình cùng slot qua nhiều ngày. Mỗi zone–ngày có một mức hiện tại, được tính lại mỗi 15 phút; lưu phiên bản/cutoff để nhìn lại tiến trình ngày. Không có khung dương thì NULL, active_window_count=0; ngày chưa kết thúc là tạm tính. Chỉ phục vụ dashboard, không thêm điều kiện cảnh báo. Giữ tổng trip và mẫu số để không nhầm trung bình có điều kiện với tổng lưu lượng.

### Tổng hợp cuối sau ba batch

Mỗi run đóng băng input snapshot, cutoff, archive offsets và tập cửa sổ đủ độ phủ. Chờ ba nhánh hoàn tất (kết quả thiếu dữ liệu hợp lệ khác lỗi job), sau đó tổng hợp số request, trip đón, khách trả, trip hoàn tất theo zone–khung 15 phút, ghép metadata của các kết quả, ghi staging và công bố batch view trong transaction. Một nhánh lỗi thì không công bố run hoàn chỉnh. Retry cùng run không cộng lại số liệu. Ba thống kê vẫn có bảng/grain riêng, không ép baseline và trung bình ngày thành số liệu có cùng grain với window.

Batch định kỳ đối soát đọc HDFS sự kiện thực tế; không lấy trip NYC gốc để đếm trip sau ghép. Trip hoàn tất được suy từ đủ dropoff của danh sách thành viên pickup, cần cả trạng thái/sự kiện trước cửa sổ hiện tại nếu trip đi qua nhiều cửa sổ.

### Stream 1 — Cảnh báo baseline

Đếm request trong khung 15 phút. Khi mở khung giữ bền vững cặp baseline; vượt khi prev_count <= baseline < current_count. Hai mức vượt cùng lần xử lý gộp một thông điệp, mỗi điều kiện có ID ổn định. Baseline 0 kích hoạt request đầu, thiếu một mức vẫn xét mức kia. Gắn gradient đã công bố với series_end không sau thời điểm dữ liệu xử lý. Kafka ack trước ghi request_count vượt ngưỡng tương ứng vào stream view 15 phút; retry cùng ID/tổng. Snapshot baseline không đổi giữa khung dù batch công bố mới.

### Stream 2 — Lưu lượng 60 phút và spike 15 giây

Số request mới R(t) trong [t−15s,t) so với R(t−15s) trong [t−30s,t−15s). Cảnh báo khi **R(t) > k × R(t−15s) và R(t) > M**, k>1, M>=0. Khoảng trước 0: phát nếu hiện tại >M, lý do tăng từ 0, tỷ lệ NULL. Khoảng trước thiếu dữ liệu thì không giả 0. Chỉ một cảnh báo nghiệp vụ theo phiên–zone–khoảng; retry cùng alert_id. Dữ liệu muộn trong giới hạn giữ các bucket mở để kiểm tra lại, chỉ phát nếu bucket chưa có cảnh báo và đủ dữ liệu; không thu hồi cảnh báo đã gửi, lưu count/cutoff tại lúc phát. Sau chốt cách ly theo chính sách chung.

Mỗi lần xử lý có thể upsert cùng bản ghi `(replay_id, zone_id, minute_start)` theo **event time**, cập nhật tổng phát sinh của phút. Ví dụ các delta 2,1,3,2 cho tổng 2→3→6→8; bốn lần ghi không tạo bốn snapshot cùng phút. Dùng tổng tuyệt đối và update_version để retry/stale write không cộng trùng hoặc làm tổng lùi. Cảnh báo vẫn dùng bucket 15 giây, không dùng tổng phút tăng dần. Bucket phút giữ riêng request_count, pickup_trip_count, dropoff_request_count, completed_trip_count; số liệu phút được phép ghi độc lập, quy tắc ack của Stream 1 áp dụng request_count 15 phút tương ứng.

Serving view đón khách giữ 60 phút gần nhất; tại mốc phút t: V(z,t) = tổng pickup_trip_count trong [t−60 phút,t). Lấy tổng phút mới, loại phút rời cửa sổ; không cộng các tổng rolling lại với nhau. Phút đang mở hiển thị tạm tính riêng; dashboard 60 phút chốt theo mốc phút để không đòi chia một bucket ở biên. Lúc 09:01 xuất view [08:01,09:01). Bao gồm mọi zone trong lookup và zone hợp lệ quan sát được chưa có tên; zero chỉ khi đủ coverage.

**PostgreSQL giữ toàn bộ bản ghi phút, không xóa sau 60 phút.** Chỉ state/serving view giới hạn 60 phút, cộng vùng đệm watermark khi triển khai. Không bắt buộc bảng snapshot rolling thứ hai: dashboard truy vấn lịch sử bucket phút để dựng tổng 60 phút. Dữ liệu đến muộn trước chốt cập nhật đúng bucket cũ và view liên quan; version/finality cho biết bản ghi tạm hay cuối.

### Stream 3 — Ghép và điều phối

Cache lưu request đang chờ; cache phục vụ tìm nhanh, PostgreSQL là nơi xác nhận trạng thái bền vững. Hai request cùng phiên, cả hai khoảng cách đón/đến <=500m; geography mét, không dùng zone làm điều kiện. Thứ tự ổn định: người chờ lâu nhất, khoảng cách đón, đến, requested_at rồi ID. Cặp đã có đồng ý hợp lệ từ phía người dùng: kiểm tra bằng chứng/version/hạn rồi chốt ngay, không xin lại đồng ý. Dưới khóa tạo trip, thành viên, pickup outbox và lịch dropoff trong một transaction. Trip ghép có một pickup, hai dropoff; đi riêng một pickup, một dropoff. Không chỉ dựa cache để phát pickup.

Hạn riêng ban đầu 3 phút; đề xuất không reset. Hết hạn chờ gia hạn, không tự tạo trip riêng; người còn hạn tiếp tục tìm. Thời lượng gia hạn cấu hình, số lần không giới hạn. Từ chối chủ động lưu cặp không thứ tự, không đề xuất lại trong phiên; hết hạn không được coi là từ chối. API quản trị/client tiếp nhận quyết định đã có từ phía người dùng, không triển khai giao diện thương mại trong phạm vi này. Dropoff cập nhật từng người, đủ cả hai mới hoàn tất trip; không tăng lại nhu cầu.

## 4. Kho, đối soát và cấu hình — Bảo phối hợp cả nhóm

### Bảng và công bố

Bảng nguồn/sự kiện, grain, khóa và repository tại [contracts](contracts.md). batch_window_counts và stream_window_counts lưu riêng; tuyệt đối không cộng hai view. stream_minute_counts là lịch sử phút của dashboard. Các baseline, gradient và daily_pickup_averages có phiên bản; batch_runs quản lý trạng thái công bố toàn run. Stream ghi số đếm đang mở không làm baseline đổi ngay.

Chỉ dọn dữ liệu vận hành kết thúc sau khi tổng hợp bền vững, raw/journal đã có receipt HDFS, lịch đã xử lý và dedup còn bảo vệ retry. Không dọn request chờ/gia hạn; không áp dụng retention vận hành lên lịch sử dashboard phút hoặc batch/stream view trong phạm vi hiện tại. Không tăng biến số xe rảnh khi trả khách.

### Đối soát số đếm

So cùng scope/replay, zone, window_start/end và tập sự kiện đủ độ phủ. Batch chờ archive đã commit, stream đã xử lý cùng phạm vi offset và cửa sổ đã chốt; scheduler tới phút 15 không tự chứng minh đã đủ dữ liệu. Cửa sổ chưa đủ là pending, không mismatch. Event muộn sau chốt được loại/cách ly thống nhất hai phía theo chính sách event-time/watermark và metadata admission lưu trong snapshot để batch tái lập; không lấy số đếm stream làm đầu vào đối chứng. View 60 phút chỉ so với batch đếm đúng 60 phút tại cùng as_of.

Ví dụ zone A, 08:00–08:15: năm request A–E; A–B ghép, C–E chốt riêng; tất cả đón và trả trong cửa sổ. Batch và stream đều phải ra **5 request, 4 trip đón, 5 khách trả, 4 trip hoàn tất, 1 trip ghép**. Khi trả khác zone phải đối soát mỗi zone theo loại đại lượng, không gán tất cả về zone đón. Hai view bằng nhau xác nhận phép đếm nhất quán, chưa thay kiểm tra ghép/cảnh báo.

### 4.1–4.2. Kiểm thử và tích hợp do cả nhóm thực hiện

Khởi tạo baseline từ history trước, sau đó replay và chạy ba stream, archive, publisher và simulator. Batch định kỳ đọc sự kiện archive độc lập, chạy ba phép tính rồi tổng hợp/công bố cuối. Các nhánh cùng dùng clock và scope. Fixture/test/báo cáo hiện có là tài liệu cũ cần cả nhóm tự cập nhật; chưa sửa hoặc chạy nghiệm thu toàn tuyến ở lần cập nhật docs này.

### 4.3. Cấu hình

| Tham số | Quy tắc |
| --- | --- |
| business_timezone | America/New_York; DST theo chính sách nguồn rõ ràng |
| batch_interval / business_window | 15 phút |
| stream_trigger / spike_interval | 15 giây; thời gian xử lý có thể làm kết quả đến trễ |
| minute_bucket | 1 phút, upsert theo event time |
| serving_horizon | 60 phút; PostgreSQL giữ toàn bộ lịch sử phút |
| trend_window_count | K mặc định 4, >=2; không đi qua ngày trước |
| spike_multiplier / spike_min_requests | k>1, M>=0; phải cấu hình trước chạy, không tự đặt ngưỡng |
| baseline_history_range | Số ngày/tuần hoặc khoảng; không dùng ngày áp dụng/tương lai |
| pickup/dropoff matching radius | Mỗi bán kính <=500m |
| initial_wait / extension_duration | Ban đầu 3 phút; gia hạn cần cấu hình |
| replay clock / seed | Clock chung; seed tọa độ ổn định |
| watermark / retry horizon | Cấu hình; admission/coverage được ghi để đối soát |
| operational retention | Chỉ dọn khi đủ điều kiện archive/dedup; loại trừ lịch sử phân tích |

Khu vực triển khai: ingestion của Chính; pipeline của Mạnh; warehouse/SQL của Bảo; shared là hợp đồng chung. Scripts chỉ gọi module. Xem [bản đồ giao việc](README.md).
