# Thực hành Kafka trên LearnTrack

Đọc [README](../README.md) để chạy stack local. Các ví dụ dưới đây dùng PowerShell ở thư mục gốc. Dùng số enrollment mới mỗi khi muốn tạo thêm dữ liệu. Không xóa volume hoặc reset group chính để làm lại bài.

```powershell
$dc = @('-f','infra/compose.local.yml','-f','infra/compose.apps.yml')
$lab = 'kafka-lab/target/kafka-lab-1.0.0-SNAPSHOT.jar'
docker compose @dc ps
```

## 1. Theo dõi một event từ đầu đến cuối

```powershell
.\scripts\seed.ps1 -Enrollment 110
.\scripts\demo.ps1 -Enrollment 110
docker compose @dc logs --since 3m enrollment-service progress-service completion-router badge-service |
  Select-String 'ACK trace|Routed trace|outcome='
docker compose @dc exec -T postgres psql -U enrollment -d enrollment_db -c "SELECT version,status,attempts,event_id,trace_id FROM outbox_event WHERE enrollment_id='e0000000-0000-0000-0000-000000000110' ORDER BY version"
docker compose @dc exec -T postgres psql -U progress -d progress_db -c "SELECT * FROM progress_view WHERE enrollment_id='e0000000-0000-0000-0000-000000000110'"
docker compose @dc exec -T postgres psql -U badge -d badge_db -c "SELECT * FROM badge WHERE enrollment_id='e0000000-0000-0000-0000-000000000110'"
```

So sánh eventId của lần ghi cuối với sourceEventId ở router. ID mới do router sinh phải trùng event_id trong badge. Có ba dòng PUBLISHED cho bốn request. Xem thêm `http://127.0.0.1:8081/actuator/metrics/outbox.pending`, `http://127.0.0.1:8082/actuator/metrics/progress.events` và `http://127.0.0.1:8084/actuator/metrics/badge.events`. Counter thường chỉ xuất hiện sau lần xử lý đầu tiên của process.

## 2. Tạo lag mà không tắt producer

```powershell
.\scripts\seed.ps1 -Enrollment 111
docker compose @dc stop progress-service
try {
    $resource='api/v1/enrollments/e0000000-0000-0000-0000-000000000111'
    foreach($i in 1..3) {
        $lesson="10000000-0000-0000-0000-00000000000$i"
        Invoke-RestMethod -Method Put "http://127.0.0.1:8081/$resource/lessons/$lesson/completion"
    }
    Start-Sleep -Seconds 6
    Invoke-RestMethod "http://127.0.0.1:8084/$resource/badges"
    docker compose @dc exec -T kafka1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:29092 --describe --group progress-view-v1
} finally {
    docker compose @dc up -d --no-deps --wait progress-service
}
.\scripts\demo.ps1 -Enrollment 111
.\scripts\inspect-groups.ps1
```

Khi cả service dừng, API 8082 cũng dừng. Badge vẫn có thể được cấp. Sau khi bật lại, ba record đã ghi được đọc từ offset cũ. Chạy lại demo với cùng ID để kiểm tra trạng thái cuối mà không tạo thêm completion. Nếu chỉ muốn quan sát dữ liệu cũ qua HTTP, chạy riêng progress với `SPRING_KAFKA_LISTENER_AUTO_STARTUP=false` và bật lại sau khi đo.

## 3. Assignment và rebalance

Một instance đang chạy, tạo thêm ba instance không publish cổng host để tránh đụng 8082. Không đặt `--service-ports`. Dùng tên mới nếu đã có container trùng tên.

```powershell
.\scripts\inspect-groups.ps1
docker compose @dc run -d --rm --no-deps --name learntrack-scale-1 progress-service
# Chờ group về Stable rồi xem hai thành viên.
.\scripts\inspect-groups.ps1
docker compose @dc run -d --rm --no-deps --name learntrack-scale-2 progress-service
docker compose @dc run -d --rm --no-deps --name learntrack-scale-3 progress-service
.\scripts\inspect-groups.ps1
docker stop learntrack-scale-1 learntrack-scale-2 learntrack-scale-3
.\scripts\inspect-groups.ps1
```

Đợi các app khởi động rồi gọi lại lệnh inspect nếu chưa thấy thay đổi. Để mô phỏng mất heartbeat trên một instance phụ thay vì rời group chủ động, dùng `docker pause learntrack-scale-1`, đợi hết session timeout, inspect, sau đó `docker unpause learntrack-scale-1` trước khi dừng. Kiểm tra các partition có được chuyển sang member khác.

Tạo tải với `.\scripts\load.ps1` trên E3–E102. Các PUT lặp được nên chạy lại trên dataset cũ không tăng lag. Xem tổng số lần xử lý bằng SQL và đối chiếu số outbox với số snapshot. Mỗi enrollment đầy đủ có ba event và một snapshot.

## 4. Commit, replay, high watermark

```powershell
java -jar $lab delivery manual
java -jar $lab delivery auto
java -jar $lab delivery at-most-once
java -jar $lab watermark
java -jar $lab replay
```

Mỗi bài delivery tự tạo một record trên partition 0, seek tới đúng offset vừa tạo rồi in position trước và sau commit và lúc restart. Các bài này dùng `assign`, không dùng group assignment tự động. Auto commit có thể phụ thuộc thời điểm client gửi commit. Bài watermark dùng partition 1 để không trộn dữ liệu vào phép đo delivery.

Bài replay chụp end offsets của `learning.progress.v1` và dựng bảng tạm trong RAM. Lệnh không cập nhật `progress_db`. So sánh với GET hoặc chạy SQL ở bài 1. Không sử dụng kết quả bộ nhớ làm bản sao lưu lâu dài.

## 5. Abort transaction và thử lại không chặn

```powershell
$env:LAB_ABORT_ONCE='true'
$env:LAB_BADGE_FAILURES='2'
try {
    docker compose @dc up -d --no-deps --wait completion-router badge-service
    .\scripts\seed.ps1 -Enrollment 112
    .\scripts\demo.ps1 -Enrollment 112
    docker compose @dc logs --since 3m completion-router badge-service |
        Select-String 'Lab abort|rolled back|Routed trace|Lab failure|outcome='
    java -jar $lab inspect learning.completed.v1 read_uncommitted
    java -jar $lab inspect learning.completed.v1 read_committed
} finally {
    Remove-Item Env:LAB_ABORT_ONCE,Env:LAB_BADGE_FAILURES -ErrorAction SilentlyContinue
    docker compose @dc up -d --no-deps --wait completion-router badge-service
}
```

Các cờ lỗi có hiệu lực cho process, nên để các event cũ xử lý xong trước khi bật. CLI in tối đa 40 record đầu nhưng đếm toàn bộ đến mốc end. So sánh tổng số ở hai isolation level. Nếu log đã có các lần abort trước thì chênh lệch có thể lớn hơn một. Dùng log traceId để tìm event của lần thử hiện tại.

## 6. DLT và redrive

```powershell
$env:LAB_BADGE_FAILURES='4'
try {
    docker compose @dc up -d --no-deps --wait badge-service
    .\scripts\seed.ps1 -Enrollment 113
    .\scripts\demo.ps1 -Mode Mvp -Enrollment 113
    Start-Sleep -Seconds 14
    java -jar $lab inspect learning.completed.v1-dlt
} finally {
    Remove-Item Env:LAB_BADGE_FAILURES -ErrorAction SilentlyContinue
    docker compose @dc up -d --no-deps --wait badge-service
}
```

Xem đúng key kết thúc bằng 113. DLT hiển thị `learning.completed.v1-dlt-P offset=O`. Chọn partition P và offset O của dòng đó, không lấy vị trí của topic chính. Nếu chưa thấy, chờ thêm và xem log. Đoạn sau hỏi hai số thực vừa đọc để tránh gửi nhầm event.

```powershell
$p = [int](Read-Host 'Partition cua DLT')
$o = [long](Read-Host 'Offset cua DLT')
java -jar $lab redrive learning.completed.v1-dlt $p $o
# Chỉ chạy bước sau khi key và đích đúng, nguyên nhân đã được xử lý.
java -jar $lab redrive learning.completed.v1-dlt $p $o --send
.\scripts\demo.ps1 -Enrollment 113
```

Redrive dùng read_committed, kiểm tra record tồn tại đúng offset và giải mã trước khi gửi. Tên DLT khác được hỗ trợ là `learning.progress.v1.view.dlt` và `learning.progress.v1.router.dlt`. Với dữ liệu lỗi định dạng, giữ bản gốc để điều tra và tạo bản hợp lệ sau khi sửa nguồn. CLI không tự sửa payload.

## 7. Thử schema, retention và compaction

```powershell
Invoke-RestMethod http://127.0.0.1:18081/subjects
Invoke-RestMethod http://127.0.0.1:18081/config/learning.progress.v1-value
.\scripts\check-schema.ps1
.\mvnw.cmd -pl contracts test
java -jar $lab logs
java -jar $lab inspect lab.progress.latest.v1
java -jar $lab inspect lab.retention.v1
docker compose @dc exec -T kafka1 ls -lh /var/lib/kafka/data/lab.retention.v1-0
```

Đợi vài phút rồi chạy lại hai lệnh inspect và ls. So sánh start, end, số record, các key E1, E2 và file .log. Với compact, các offset cũ biến mất nhưng end không lùi. Với delete, start tăng. Nếu active segment còn dữ liệu, ghi thêm để tạo lần roll mới. Chương trình phát khoảng 15 MiB payload mẫu mỗi lượt chạy logs.

## 8. Cụm HA và mất leader

Bản local và HA dùng lại các cổng host. Dừng local trước khi chuyển. DB và log hai môi trường được tách bằng tên project. Câu lệnh dưới đây dùng Kafka CLI qua container đang sống và chỉ gây lỗi trên project HA của LearnTrack.

```powershell
docker compose @dc down
$ha=@('-f','infra/compose.ha.yml')
docker compose @ha up -d --wait
$env:KAFKA_SERVERS='127.0.0.1:19092,127.0.0.1:19093,127.0.0.1:19094'
java -jar $lab bootstrap ha
java -jar $lab probe
docker compose @ha exec -T kafka1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:29092 describe --status
docker compose @ha exec -T kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --describe --topic lab.delivery.v1
```

Đọc Leader của partition 0. Trong ví dụ bên dưới đặt số broker từ kết quả vừa xem. Không dừng thêm broker. Khi còn hai ISR, probe thứ nhất phải được ACK, probe thứ hai dự kiến timeout sau khoảng 15 giây vì `lab.isr.v1` yêu cầu ba ISR. Đây là lần chạy có chủ đích trả mã lỗi.

```powershell
$leader=[int](Read-Host 'Leader cua partition 0')
if ($leader -notin 1,2,3) {throw 'Expected 1, 2 or 3'}
$other=if($leader -eq 1){'kafka2'}else{'kafka1'}
try {
    docker compose @ha stop "kafka$leader"
    docker compose @ha exec -T $other /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --describe --topic lab.delivery.v1
    java -jar $lab probe
} finally {
    docker compose @ha start "kafka$leader"
}
docker compose @ha exec -T kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --describe --topic lab.delivery.v1
# Đợi đủ 3 ISR rồi thử lại.
java -jar $lab probe
java -jar $lab inspect lab.delivery.v1
docker compose @ha down
Remove-Item Env:KAFKA_SERVERS
docker compose @dc up -d --wait
```

Nếu chạy cả bốn app với hạ tầng HA, đặt `$env:INTERNAL_KAFKA_SERVERS='kafka1:29092,kafka2:29092,kafka3:29092'` trước khi ghép file compose.apps.yml. Gỡ biến đó khi quay lại local. Tách biệt các địa chỉ host và địa chỉ service Docker.

## 9. Kết quả đã quan sát khi triển khai

Đây là dữ liệu từ các lần chạy trên Docker Desktop. Offset phản ánh lịch sử riêng của từng lần đo.

| Phép thử | Kết quả |
| --- | --- |
| PUT lặp E1/L1 | HTTP 201 rồi 200, cùng event ID. Progress nhận partition 2, offset 0, version 1. |
| Giao dịch router | Lỗi sau send, rollback rồi xử lý lại. Trên completed partition 2, read_uncommitted thấy offset 0 và 2. Read_committed chỉ thấy 2. |
| Retry E1 | Lỗi ở topic chính và retry-1000, cấp thành công tại retry-2000. |
| 100 enrollment bổ sung | Sau E1, E2 và 100 lượt mới, DB ghi có 306 dòng PUBLISHED, DB đọc có 102 dòng v3, DB badge có 102 huy hiệu. |
| DLT của E103 | Lỗi bốn lần, vào DLT partition 0 offset 0. Sau redrive đến completed partition 0 offset 66, GET trả một huy hiệu. |
| Scale sau E103 | Bốn member của progress, ba member có một partition và một member rảnh. Offset cuối lần lượt 99, 93, 117. Lag từng partition bằng 0. |
| Watermark | Transaction mở cho HW 1 và LSO 0. Abort xong HW và LSO đều bằng 2. |
| Retention và compaction | Retention lúc đầu 240 record, sau đó 0 với start và end cùng 80 mỗi partition. Log compact còn E1:v3 ở offset 3 và tombstone E2 ở 4 trong nhóm key ví dụ. |
| Failover | Cụm thử nghiệm ba broker dùng cổng host riêng. Partition 0 đổi leader 3 → 1. ISR còn 1,2. Topic min ISR 2 ghi được, topic min ISR 3 timeout. Khôi phục đủ ISR và đọc lại được ba record đã ACK ở offset 0, 1, 2. |
| Kiểm tra build | Maven Wrapper clean verify chạy 11 test, gồm codec, schema hai chiều, quy tắc kiến trúc, mapping và PostgreSQL thật bằng Testcontainers. |

## 10. Khi kết quả khác dự kiến

| Hiện tượng | Kiểm tra |
| --- | --- |
| PUT thành công nhưng không có progress | Xem `outbox_event.status`, `attempts`, `last_error`, log ACK và group `progress-view-v1`. Kiểm tra bootstrap đã chạy và schema có mặt. |
| Một enrollment mãi không tăng version ở consumer | Tìm version nhỏ nhất còn PENDING hoặc FAILED của chính key đó. Sau khi sửa lỗi, quản trị viên có thể đặt lại đúng dòng FAILED thành PENDING với attempts 0 và next_attempt_at bằng now(). Giữ nguyên event ID. |
| Có progress 3/3 nhưng không có badge | Xem log router, completed ở read_committed, group `badge-v1`, retry topic và DLT. Chưa đủ 3/3 thì mapper không sinh event. |
| Kafka reachable nhưng fetch liên tục lỗi | Kiểm tra client đang ở host hay container và địa chỉ được quảng bá qua listener. Kiểm tra trạng thái broker, Registry và topic nội bộ. |
| Bảng có kết quả cũ ngay từ đầu | Volume giữ lịch sử, dùng seed với một số mới. Các counter của Micrometer được tính lại khi restart process. |
