# LearnTrack · Học Kafka bằng bốn microservice Spring Boot

Hãy gửi một bài học hai lần rồi kiểm tra vì sao tiến độ chỉ tăng một lần. Sau đó thử dừng consumer, abort một Kafka transaction và đẩy một event qua DLT. Bạn có thể quan sát cả HTTP, PostgreSQL và Kafka.

**[Đọc hướng dẫn chi tiết về 65 khái niệm Kafka](docs/KAFKA.md)** · [Bài thực hành và kết quả](docs/LABS.md) · [Kế hoạch ban đầu](PLAN.md)

## Kiểm thử

[Hướng dẫn kiểm thử](docs/TESTING.md) giải thích từng tầng, cách chạy riêng và cách đọc báo cáo. Bộ black-box khởi tạo môi trường tạm, không cần chạy stack local trước.

```powershell
.\mvnw.cmd test "-DexcludedGroups=component"  # Nhanh, không cần Docker
.\mvnw.cmd clean verify                       # Gồm Testcontainers và ngưỡng JaCoCo
.\scripts\coverage.ps1
.\scripts\blackbox.ps1 -SkipBuild             # Dùng các JAR vừa tạo
```

## Khởi động với PowerShell

**Nếu nâng cấp từ bản cũ**, ngừng nhận PUT mới và để bản cũ gửi hết sự kiện. Kiểm tra `SELECT status, count(*) FROM outbox_event GROUP BY status` trong `enrollment_db` rồi dừng các instance enrollment cũ. Flyway V2 dừng nếu còn dòng `PENDING` hoặc `FAILED`. Hãy khắc phục lỗi gửi bằng bản cũ rồi chạy lại. Dữ liệu đã phát được giữ trong `legacy_published_events` nếu có. DB mới không có bảng chờ gửi.

Cần JDK 21, PowerShell 7 và Docker Desktop chạy Linux containers. Lần đầu Maven Wrapper tải Maven 3.9.9, dependency từ Maven Central, Confluent và các image từ Docker Hub. Chạy tại thư mục chứa README. Testcontainers cần Docker ngay cả khi chỉ chạy `verify`.

```powershell
$dc = @('-f','infra/compose.local.yml','-f','infra/compose.apps.yml')
docker compose @dc up -d --wait postgres kafka1 registry
.\mvnw.cmd -B -ntp clean verify
$lab = 'kafka-lab/target/kafka-lab-1.0.0-SNAPSHOT.jar'
java -jar $lab bootstrap local
docker compose @dc up -d --build --wait
.\scripts\demo.ps1
```

Kiểm tra mỗi bước thành công trước khi chạy bước tiếp theo. Nếu hạ tầng đã chạy, dùng `docker compose @dc ps`. Lệnh bootstrap tạo các topic còn thiếu và đăng ký schema bằng serializer, chạy lại được. Sau khi thay đổi code cần build lại JAR trước khi build image. Các Dockerfile chỉ đóng gói JAR đã build.

**Muốn thử event mới khi đã chạy demo?** E1–E102 có sẵn, bài thử tải dùng E3–E102. Mỗi lần muốn quan sát từ đầu, chọn số chưa dùng từ 103 trở lên.

```powershell
.\scripts\seed.ps1 -Enrollment 104
.\scripts\demo.ps1 -Enrollment 104
.\scripts\inspect-groups.ps1
.\scripts\check-schema.ps1
```

Kỳ vọng HTTP `201, 200, 201, 201` cho L1, L1, L3, L2. Lần thứ hai cùng event ID với lần đầu. Kết thúc có `PASS Full`, tiến độ v3, đúng một huy hiệu. Chạy lại cùng ID trả bốn lần `200` và không phát thêm event. API đọc cập nhật bất đồng bộ.

## Luồng xử lý

```mermaid
flowchart LR
  PUT --> E[enrollment-service]
  E --> DB[(enrollment_db)]
  E -->|KafkaTemplate.send · LessonCompleted| A[learning.progress.v1]
  A --> P[progress-service]
  P --> PG[(progress_db)]
  A --> R[completion-router]
  R -->|CourseCompleted| B[learning.completed.v1]
  B --> H[badge-service]
  H --> BG[(badge_db)]
  H --> T[retry topics]
  T --> H
  H --> D[DLT]
```

`CompletionService` flush thay đổi JPA, gọi `KafkaTemplate.send(record)`, đợi broker ACK rồi commit PostgreSQL. PUT mới trả `201` sau khi cả hai bước thành công. PUT lặp trả `200` với snapshot cũ. Nếu không xác nhận được việc gửi, DB rollback và API trả `503 PUBLISH_UNCONFIRMED`. Có thể thử lại cùng PUT. Không có tác vụ gửi bù.

**Nếu mất ACK hoặc DB lỗi sau ACK**, Kafka vẫn có thể chứa sự kiện dù DB rollback. Xem [cấu hình và tình huống lỗi](docs/KAFKA.md#direct-send). Cụm local có một broker. [Lab HA](docs/LABS.md) dùng ba broker, ba bản sao và yêu cầu ít nhất hai replica trong ISR.

| Cổng | API hoặc kết nối | Vai trò |
| --- | --- | --- |
| 8081 | `PUT /api/v1/enrollments/{id}/lessons/{lessonId}/completion` | Gửi trực tiếp, chờ ACK rồi commit DB |
| 8082 | `GET /api/v1/enrollments/{id}/progress` | Bảng đọc có version, trả 404 nếu chưa có snapshot |
| 8083 | `GET /actuator/health` | Worker Kafka → Kafka, chỉ có endpoints quản trị |
| 8084 | `GET /api/v1/enrollments/{id}/badges` | Đọc huy hiệu, danh sách rỗng nếu chưa có |
| 19092 / 18081 / 15432 | Kafka / Schema Registry / PostgreSQL | Kết nối từ máy host |
| 29092 / 8081 / 5432 | `kafka1` / `registry` / `postgres` | Kết nối trong mạng Docker |

```powershell
$id='e0000000-0000-0000-0000-000000000001'
$lesson='10000000-0000-0000-0000-000000000001'
Invoke-RestMethod -Method Put "http://localhost:8081/api/v1/enrollments/$id/lessons/$lesson/completion"
Invoke-RestMethod "http://localhost:8082/api/v1/enrollments/$id/progress"
Invoke-RestMethod "http://localhost:8084/api/v1/enrollments/$id/badges"
docker compose @dc logs --tail 30 enrollment-service progress-service
```

## Phát triển và vận hành

- `contracts` là thư viện Java sinh code Avro/Protobuf và chuẩn hóa wire format. `kafka-lab` là CLI chạy khi cần. Bốn service không phụ thuộc Maven lẫn nhau.
- Dùng Spring Boot 4.2.0, Kafka 4.4.0 KRaft, Registry 8.1.1, serializer Confluent 8.4.1, Protobuf 4.34.0, PostgreSQL 17, Flyway và Spring Data JPA (Hibernate). Flyway quản lý schema, Hibernate kiểm tra mapping khi khởi động (`ddl-auto=validate`). Ba service dùng PostgreSQL đều tắt `open-in-view`. Xem [cách JPA xử lý đồng thời khi gửi Kafka](docs/KAFKA.md#jpa). Ba DB và quyền truy cập được tạo trong [init.sql](infra/init.sql).
- Maven dùng phiên bản Lombok do Spring Boot quản lý và loại thư viện này khỏi các JAR chạy service. Nếu IDE báo thiếu constructor hoặc getter, hãy đồng bộ lại Maven và kiểm tra annotation processing. Xem [quy ước dùng Lombok](PLAN.md#dùng-lombok-trong-các-service).
- Chạy từ IDE bằng các lớp `*Application` sau khi đã chạy hạ tầng và bootstrap. Dừng container của service tương ứng để tránh trùng cổng. Tham số có thể đổi qua `KAFKA_SERVERS`, `REGISTRY_URL`, `DB_HOST`, `DB_PORT`, `SERVER_PORT`, `SPRING_DATASOURCE_PASSWORD`.
- Để kiểm tra riêng một service, chạy `.\mvnw.cmd -pl progress-service -am verify` rồi `docker compose @dc up -d --build --no-deps --wait progress-service`. Nếu thay đổi contracts, build lại các module sử dụng schema.
- Dừng và giữ dữ liệu bằng `docker compose @dc down`. Volume giữ cả dữ liệu và group offset. Thay đổi init.sql chỉ tác động khi tạo volume mới. Flyway quản lý thay đổi bảng sau đó.
- Đây là môi trường học cục bộ, dùng mật khẩu mẫu, Kafka PLAINTEXT và API không xác thực. Chỉ mở cổng host trên loopback. Không chạy đồng thời cấu hình local và HA trên cùng các cổng.
- Nếu Maven gặp lỗi do định dạng, chạy `.\mvnw.cmd spotless:apply` rồi `.\mvnw.cmd verify`. Module kiểm thử HTTP độc lập dùng `.\mvnw.cmd -f blackbox-tests/pom.xml spotless:apply`. [CI](.github/workflows/verify.yml) kiểm tra luồng hoàn thành khi router abort một lần và badge gặp hai lỗi tạm thời.
