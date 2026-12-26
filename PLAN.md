# Kế hoạch xây dựng LearnTrack với Spring Boot Microservices và Kafka

> **Cập nhật sau triển khai** — Xem [README](README.md) để chạy đúng phiên bản hiện có và [hướng dẫn Kafka](docs/KAFKA.md) để đối chiếu từng mục. Kế hoạch dưới đây giữ các mục tiêu thiết kế ban đầu. Bản triển khai dùng Spring Data JPA với Hibernate và Flyway, một thư viện contracts sinh class chung, replay vào bộ nhớ, redrive badge về topic completed và script Compose cho kiểm thử Kafka/Registry. PostgreSQL được kiểm thử riêng bằng Testcontainers. Chưa có chuyển đổi dữ liệu outbox qua nhiều thế hệ schema hay cơ chế tự bầu relay dự phòng.

**Mục tiêu** — Xây backend theo dõi tiến độ học và cấp huy hiệu bằng bốn microservice Spring Boot. Mỗi service có thể build, khởi động, dừng và triển khai riêng. Kafka là kênh trao đổi dữ liệu nghiệp vụ duy nhất giữa các service.

**MVP (M0–M2)** chạy `enrollment-service` và `progress-service` cùng PostgreSQL, một broker KRaft và Schema Registry. M3 thực hành scale consumer. M4 thêm `completion-router` và `badge-service`. Chỉ cần cụm ba nút khi thử chịu lỗi ở M5.

**Không dùng CDC, Debezium hay Kafka Connect.** Trong `enrollment-service`, ứng dụng ghi event vào bảng outbox cùng transaction với dữ liệu nghiệp vụ. Một tác vụ Spring `@Scheduled` định kỳ đọc các dòng chờ gửi và phát qua `KafkaTemplate`. Cách này giữ được event khi broker tạm ngừng mà không cần đọc WAL hay chạy connector.

Giới hạn phạm vi ở backend chạy local với dữ liệu mẫu. Gọi trực tiếp từng API theo cổng, bỏ qua gateway, service discovery, đăng nhập và frontend. Bỏ ZooKeeper và các API đã bị loại bỏ. Auto commit và at-most-once chỉ dùng trong bài thực hành riêng.

### Tra cứu theo 5 nhóm kiến thức

| Nhóm | Mốc thực hành | Câu hỏi cần trả lời bằng kết quả chạy |
| --- | --- | --- |
| Fundamentals · 13 mục | M0–M2, mục 4 | Hai record có cùng event ID nhưng khác offset xuất hiện khi nào? |
| Consumer Management · 13 mục | M2–M3 | Khi restart, consumer sẽ đọc lại từ đâu và consumer nào nhận partition? |
| Replication · 11 mục | M5 | Mất một broker thì khi nào vẫn ghi được, khi nào phải từ chối ghi? |
| Reliability · 15 mục | M1–M4 | Nếu tiến trình chết ngay sau ACK hoặc DB commit, điều gì có thể bị lặp? |
| Message Management · 13 mục | M0, M4, M6 | Sau khi nâng schema hoặc dọn log, có thể đọc và dựng lại dữ liệu nào? |

## 1. Kịch bản và hợp đồng API

Seed hai lượt đăng ký học `E1`, `E2` cho cùng khóa có ba bài `L1`, `L2`, `L3`. Đây là bí danh cho UUID cố định trong fixture. Mỗi bài chỉ được tính một lần cho mỗi lượt đăng ký, có thể học theo thứ tự bất kỳ.

| API | Hành vi cần triển khai | Nghiệm thu |
| --- | --- | --- |
| `PUT /api/v1/enrollments/{id}/lessons/{lessonId}/completion` | Ghi hoàn thành bài học và outbox trong một transaction PostgreSQL. | Lần đầu trả `201` và `{eventId, version, completedCount, totalLessons}`. Gọi lại trả `200` với kết quả ban đầu, không tăng version hay phát event mới. |
| `GET /api/v1/enrollments/{id}/progress` | Đọc bảng tổng hợp do consumer cập nhật. | Trả `200` với `{completedCount, totalLessons, status, appliedVersion}`. Ban đầu là `0/3`, version 0. |
| `GET /api/v1/enrollments/{id}/badges` | Đọc huy hiệu đã cấp, bổ sung ở M4. | Trả danh sách rỗng hoặc đúng một huy hiệu `COURSE_FINISHER`. |

UUID sai định dạng trả `400`. API ghi trả `404` nếu đăng ký hoặc bài học không hợp lệ và chỉ trả thành công sau khi DB commit. API tiến độ trả `404 PROGRESS_NOT_FOUND` nếu chưa có dữ liệu cục bộ. API huy hiệu trả `200 []` khi chưa có huy hiệu cho UUID đó. Hai API đọc không gọi ngược sang service ghi để kiểm tra ID. Chuẩn hóa lỗi bằng `ProblemDetail` có `code` và `traceId`.

Client so sánh `appliedVersion` với `version` từ PUT. Khi `appliedVersion >= version`, bảng tiến độ đã bắt kịp lần ghi đó. Huy hiệu được cấp độc lập nên có thể xuất hiện trước hoặc sau khi bảng tiến độ cập nhật.

**Demo xuyên suốt** — Gửi lần lượt `E1/L1`, `E1/L1`, `E1/L3`, `E1/L2`. MVP cần ba lần ghi mới, ba event nghiệp vụ khác nhau và tiến độ cuối `3/3 COMPLETED`. Từ M4, kiểm tra thêm đúng một huy hiệu. Tạm dừng listener của `progress-service` nhưng vẫn giữ API đọc hoạt động, rồi ghi cho `E2` để thấy bảng đọc tạm thời chậm hơn dữ liệu ghi.

## 2. Kiến trúc và môi trường

| Microservice | Cổng local | Trách nhiệm | Dữ liệu sở hữu |
| --- | --- | --- | --- |
| `enrollment-service` | 8081 | Nhận PUT, kiểm tra bài học, cập nhật số bài và phát `LessonCompleted` qua polling outbox. | `enrollment_db` |
| `progress-service` | 8082 | Đọc `LessonCompleted` với group `progress-view-v1`, cập nhật bảng tiến độ và phục vụ GET progress. | `progress_db` |
| `completion-router` | 8083 | Worker đọc cùng topic với group `completion-router-v1`, phát `CourseCompleted` khi đủ số bài. Chỉ mở HTTP cho Actuator. | Không cần DB, dùng Kafka transaction. |
| `badge-service` | 8084 | Đọc `CourseCompleted` với group `badge-v1`, cấp huy hiệu một lần và phục vụ GET badges. | `badge_db` |

```text
PUT :8081 → enrollment-service → enrollment_db (completion + enrollment + outbox)
               └─ @Scheduled → KafkaTemplate (key = enrollmentId)
                    └─ learning.progress.v1 (Avro)
                         ├─ progress-service → progress_db → GET :8082
                         └─ completion-router → Kafka transaction
                              └─ learning.completed.v1 (Protobuf)
                                   └─ badge-service → badge_db → GET :8084
                                        └─ lỗi tạm thời → retry topics → DLT
```

**Ranh giới dữ liệu** — Local dùng một PostgreSQL instance với ba database, ba tài khoản ứng dụng và ba bộ migration Flyway. Chỉ cấp quyền kết nối và truy cập database thuộc service tương ứng. Không join xuyên service hoặc chia sẻ entity. `completion-router` không phụ thuộc JPA, Flyway hay thông tin đăng nhập PostgreSQL.

- **Monorepo Maven multi-module**, Java 21 LTS, Spring Boot 4.2.0, Actuator/Micrometer và `spring-boot-starter-kafka`. Các service có REST nghiệp vụ dùng Spring MVC và Validation. Các service sở hữu DB dùng Data JPA, Flyway và PostgreSQL. Để [Spring Boot BOM](https://docs.spring.io/spring-boot/appendix/dependency-versions/coordinates.html) quản lý Spring Kafka và Kafka client. Kiểm tra [yêu cầu JDK](https://docs.spring.io/spring-boot/system-requirements.html) và dùng Maven Wrapper.
- **Hạ tầng** dùng Docker Compose, [Apache Kafka 4.4.0](https://kafka.apache.org/44/getting-started/quickstart/) chạy KRaft, Confluent Schema Registry và các serializer Avro/Protobuf. M0 chốt tag Registry và phiên bản thư viện cùng dòng sau khi thử đọc/ghi cả hai định dạng. Kiểm tra `dependency:tree` để tránh kéo thêm phiên bản Kafka client. Không dùng tag `latest`.
- **Chế độ chạy** dùng hai file hạ tầng Compose độc lập `compose.local.yml` và `compose.ha.yml` với tên project, volume và cluster ID riêng. Tách địa chỉ broker cho host và mạng container. Dùng health check và script khởi tạo topic lặp được, tắt tự tạo topic. Chạy từng service từ IDE hoặc ghép thêm `compose.apps.yml` để chạy các image độc lập. Chỉ mở cổng host trên localhost. Đặt cổng Schema Registry trên host là `18081` để tránh trùng với API ghi.

| Thông số | `local` và CI cơ bản | `ha` |
| --- | --- | --- |
| Broker và controller | 1 nút kiêm hai vai trò | 3 nút kiêm hai vai trò, cần 2 controller để có quorum |
| Replication factor (RF) / `min.insync.replicas` | 1 / 1 | 3 / 2 |
| Topic nội bộ | RF 1 cho offsets, transaction state và schema, transaction state min ISR 1 | RF 3, transaction state min ISR 2, kiểm tra ISR trước khi thử lỗi |
| Mục đích | Phát triển nhanh, thử transaction, không có dự phòng | Mất một nút vẫn có thể ghi sau khi bầu lại leader nếu còn đủ ISR |

Đặt các giá trị nội bộ trước khi khởi tạo cluster. Kiểm tra riêng `__consumer_offsets`, `__transaction_state` và `_schemas`. Ba nút cùng máy chỉ mô phỏng lỗi tiến trình. Xem [vai trò broker và controller trong KRaft](https://kafka.apache.org/44/operations/kraft/).

## 3. Quy ước code rút ra từ workspace

Đường dẫn bên dưới tính từ thư mục chứa `kafka-learning`. Tham khảo cách chia trách nhiệm và test, giữ dự án mới độc lập.

| Mã đã tham khảo | Áp dụng vào LearnTrack |
| --- | --- |
| `e-learning/backend` · [CourseController](../e-learning/backend/src/main/java/com/khangdev/elearningbe/controller/CourseController.java) và [CourseEventOutboxServiceImpl](../e-learning/backend/src/main/java/com/khangdev/elearningbe/service/impl/course/CourseEventOutboxServiceImpl.java) | Tách DTO và service. Đặt transaction ở use case. `OutboxWriter.record()` trên bean riêng dùng `Propagation.MANDATORY` để phát hiện gọi ngoài transaction. |
| [OutboxPublisher](../e-learning/backend/src/main/java/com/khangdev/elearningbe/service/impl/course/OutboxPublisher.java) và [CoursePipelineMetrics](../e-learning/backend/src/main/java/com/khangdev/elearningbe/observability/CoursePipelineMetrics.java) | Giữ cơ chế chờ broker xác nhận, đếm số lần gửi và đo backlog. Tách việc chờ Kafka khỏi transaction giữ khóa DB. |
| [KafkaConfig](../e-learning/backend/src/main/java/com/khangdev/elearningbe/configuration/KafkaConfig.java) và [CourseIndexImpl](../e-learning/backend/src/main/java/com/khangdev/elearningbe/service/impl/course/CourseIndexImpl.java) | Học cách ack sau commit, bỏ event cũ, retry và DLT. Tách cấu hình theo listener vì mỗi luồng có yêu cầu khác nhau. |
| [OutboxEventRepositoryIntegrationTest](../e-learning/backend/src/test/java/com/khangdev/elearningbe/integration/OutboxEventRepositoryIntegrationTest.java) | Test truy vấn và khóa trên PostgreSQL thật bằng Testcontainers. Thêm test hai request đồng thời và crash sau ACK. |
| `e-commerce/backend/inventory-service` · [CatalogVariantEventListener](../e-commerce/backend/inventory-service/src/main/java/vn/commerce/inventory/messaging/CatalogVariantEventListener.java) và [CatalogVariantProjectionService](../e-commerce/backend/inventory-service/src/main/java/vn/commerce/inventory/messaging/CatalogVariantProjectionService.java) | Dự án này dùng RabbitMQ. Áp dụng cách tách listener mỏng, kiểm tra hợp đồng, inbox và version. Dùng ràng buộc unique trong DB để xử lý cả hai consumer chạy đồng thời. |
| [ArchitectureTest](../e-commerce/backend/inventory-service/src/test/java/vn/commerce/inventory/ArchitectureTest.java) | Dùng ArchUnit chặn controller gọi repository, chiều phụ thuộc ngược và vòng phụ thuộc giữa các package. |

### Dùng Lombok trong các service

- `@RequiredArgsConstructor` sinh constructor từ dependency `private final` như trong `CourseController` của e-learning và `CatalogVariantEventListener` của inventory-service. Xem [ProgressListener](progress-service/src/main/java/com/khangdev/learntrack/progress/ProgressListener.java) để thấy cách kết hợp với `@Slf4j`.
- Giữ constructor tường minh khi có bước khởi tạo riêng. [OutboxRelay](enrollment-service/src/main/java/com/khangdev/learntrack/enrollment/OutboxRelay.java) đăng ký gauge với Micrometer. [BadgeListener](badge-service/src/main/java/com/khangdev/learntrack/badge/BadgeListener.java) và [CompletionListener](completion-router/src/main/java/com/khangdev/learntrack/router/CompletionListener.java) đọc cấu hình lab qua `@Value` rồi khởi tạo trạng thái dùng chung giữa các lần nhận sự kiện.
- Theo mẫu [InventoryItem](../e-commerce/backend/inventory-service/src/main/java/vn/commerce/inventory/entity/InventoryItem.java), entity có constructor rỗng `protected` cho Hibernate và dùng `@Getter` khi cần đọc từ lớp khác. [Enrollment](enrollment-service/src/main/java/com/khangdev/learntrack/enrollment/Enrollment.java) chỉ mở getter cho `courseId`. Hàm `complete()` tăng đồng thời số bài đã học và version. Tránh `@Data` trên entity để giữ quyền thay đổi trạng thái trong các hàm nghiệp vụ.
- [LessonCompletion](enrollment-service/src/main/java/com/khangdev/learntrack/enrollment/LessonCompletion.java) dùng `@AllArgsConstructor(access = AccessLevel.PACKAGE)` để tạo snapshot. DTO và khóa ghép vẫn dùng Java `record`.

### Cấu trúc đề xuất

Tham khảo [POM cha của e-commerce](../e-commerce/backend/pom.xml) và [POM của inventory-service](../e-commerce/backend/inventory-service/pom.xml) để tách quản lý phiên bản khỏi dependency riêng của từng service.

```text
kafka-learning/
  pom.xml                    # parent, modules, dependencyManagement, pluginManagement
  mvnw, mvnw.cmd
  contracts/                 # LessonCompleted.avsc, CourseCompleted.proto, fixtures
  enrollment-service/        # CompletionService, OutboxWriter, OutboxRelay
  progress-service/          # ProgressListener, ProgressProjector, ProgressController
  completion-router/         # CompletionListener, CompletionPublisher
  badge-service/             # BadgeListener, BadgeIssuer, BadgeController
  infra/                     # Compose, bootstrap database, topic và schema
  scripts/                   # demo, inspect, replay, redrive và kiểm thử đầu cuối
```

Mỗi service có `pom.xml`, lớp `*Application`, `application.yml`, `Dockerfile`, `src/main` và `src/test` riêng. Tổ chức bên trong service theo mẫu dưới đây, chỉ tạo các package cần dùng.

```text
src/main/java/com/khangdev/learntrack/<service>/
  api/            controller, request, response và xử lý lỗi HTTP
  application/    use case và ranh giới transaction
  domain/         quy tắc nghiệp vụ
  persistence/    JPA entity, repository, inbox hoặc outbox cục bộ
  messaging/      listener, publisher, mapper, tác vụ relay nếu có
  config/         cấu hình Kafka, Clock, metrics
src/main/resources/db/migration/   # chỉ với service có DB
```

- Dùng constructor injection, DTO bất biến bằng Java `record`, `@Valid` tại biên HTTP. Không trả JPA entity qua API hay serialize entity thành event. Dùng `Instant` UTC và inject `Clock` để test được thời gian.
- Controller và listener chỉ chuyển đổi, kiểm tra đầu vào và gọi use case. Service xử lý nghiệp vụ. Repository chịu trách nhiệm khóa và truy vấn. Tạo interface khi có nhiều cách triển khai hoặc cần tách phụ thuộc bên ngoài.
- Gom cấu hình theo `@ConfigurationProperties` có validation. Mỗi service đặt `spring.application.name` riêng và tự cấu hình producer, listener, transaction manager cần dùng. Chỉ router bật Kafka container transaction.
- Thư mục `contracts/` chứa schema và dữ liệu mẫu. Mỗi module chỉ sinh Java cho schema mình sử dụng. Mapper đặt ở từng service. Không thêm dependency Maven từ service này sang service khác. Khi nâng schema, test cả cặp producer mới với consumer cũ và ngược lại theo chính sách tương thích.
- Dùng Flyway và `ddl-auto=validate`. Chạy Spotless, ArchUnit, unit test và integration test trong `verify`. Test bất đồng bộ dùng Awaitility có timeout và thông tin chẩn đoán.

## 4. Dữ liệu và hợp đồng Kafka

### Bảng PostgreSQL

| Database | Bảng | Ràng buộc và quy tắc |
| --- | --- | --- |
| `enrollment_db` | `enrollment`, `course_lesson` | Lưu khóa học, số bài cố định, số bài đã xong và version tăng dần. Khóa hàng enrollment khi ghi, kiểm tra bài thuộc khóa rồi mới tăng bộ đếm. |
| `enrollment_db` | `lesson_completion` | Unique `(enrollment_id, lesson_id)`. Lưu `event_id`, version và kết quả lúc ghi để trả lại đúng kết quả khi request lặp. |
| `enrollment_db` | `outbox_event` | PK `event_id`, unique `(enrollment_id, version)`. Lưu topic, key, snapshot JSONB bất biến, phiên bản contract, trace ID, trạng thái, attempts, next_attempt_at và lỗi gần nhất. Index theo trạng thái và thời gian đến hạn. |
| `progress_db` | `progress_view` | PK `enrollment_id`. Upsert snapshot chỉ khi version lớn hơn `applied_version`. |
| `badge_db` | `badge` | Unique `(enrollment_id, badge_type)`. Lưu event nguồn và thời điểm cấp để kiểm tra cấp trùng. |
| `progress_db` và `badge_db` | Mỗi DB có một bảng `consumer_inbox` riêng | PK `(handler, event_id)`. Dùng `INSERT … ON CONFLICT DO NOTHING` trong cùng transaction với cập nhật nghiệp vụ ở DB đó. Handler ổn định qua các lần retry. |

Dữ liệu mẫu của `enrollment-service` tạo E1, E2 và ba bài học. Fixture riêng của `progress-service` tạo hai dòng ban đầu `0/3` version 0 với cùng UUID. Với các ID khác trong bài thử tải, snapshot đầu tiên tự tạo dòng tiến độ. Không chạy fixture ghi đè tiến độ khi restart.

### Topic và consumer group

Tạo sẵn **3 partition cho mỗi topic** dưới đây, trừ khi bài lab yêu cầu khác. RF và min ISR theo môi trường. Mọi bản ghi nghiệp vụ dùng key `enrollmentId` dạng chuỗi UTF-8.

| Topic | Value và nơi đọc | Chính sách đề xuất |
| --- | --- | --- |
| `learning.progress.v1` | Avro `LessonCompleted` → hai group độc lập `progress-view-v1`, `completion-router-v1` | `delete`, 7 ngày |
| `learning.completed.v1` | Protobuf `CourseCompleted` → `badge-v1` | `delete`, 7 ngày |
| `learning.completed.v1-retry-{1000,2000,4000}` | Ba retry topic cho badge, hậu tố theo độ trễ tính bằng ms. | `delete`, 1 ngày |
| `learning.progress.v1.view.dlt`, `learning.progress.v1.router.dlt`, `learning.completed.v1-dlt` | Tách DLT theo nơi xử lý lỗi. Lưu key, bytes gốc, metadata nguồn và loại lỗi. | `delete`, 14 ngày |
| `lab.redrive.{view,router,badge}.v1` | Ba topic phục hồi theo handler, giữ định dạng record nguồn. | `delete`, 1 ngày |
| `lab.progress.latest.v1` | Snapshot theo key để dựng lại trạng thái gần nhất. | `compact` |
| `lab.delivery.v1`, `lab.retention.v1` | Dữ liệu giả để thử commit, mất xử lý và xóa segment. | `delete`, cấu hình riêng ở M6 |

**Một event nghiệp vụ có thể xuất hiện trong nhiều Kafka record.** `eventId` nhận diện sự kiện. Bộ `topic, partition, offset` nhận diện một lần ghi vào append-only log. Đọc hay commit offset không xóa record. Thứ tự chỉ được bảo đảm trong từng partition. Giữ nguyên số partition và cách serialize key trong các bài kiểm tra thứ tự.

Ví dụ dữ liệu logic của `LessonCompleted` trước khi serialize Avro, rút gọn UUID để dễ đọc.

```json
{
  "eventId": "ev-003",
  "eventType": "LessonCompleted",
  "occurredAt": "2026-01-15T08:00:00Z",
  "enrollmentId": "E1",
  "courseId": "C1",
  "lessonId": "L2",
  "version": 3,
  "completedCount": 3,
  "totalLessons": 3
}
```

- Headers chứa `traceId`, `correlationId` và `eventType`. Mỗi service chuyển tiếp trace và correlation ID, cập nhật loại event khi tạo đầu ra. Giá trị record chứa đủ dữ liệu để xử lý mà không phải truy vấn DB của service khác.
- `enrollment-service` sở hữu schema `LessonCompleted`. `completion-router` sở hữu schema `CourseCompleted` gồm `eventId, sourceEventId, enrollmentId, courseId, completedAt, version`. Dùng ID xác định từ loại event và ID nguồn, ánh xạ `occurredAt` thành `completedAt`. `badge-service` dùng `eventId` cho inbox.
- Tách version nghiệp vụ, phiên bản schema trong Registry và major version trong tên topic. Chỉ đổi tên topic khi có thay đổi phá vỡ tương thích cần chạy song song.
- Dùng serializer của Registry để tạo bytes theo topic gốc. Listener nhận `byte[]` và giải mã trong adapter để giữ được bytes lỗi. Retry và DLT dùng `ByteArraySerializer` chuyển tiếp nguyên bản, tránh serialize hai lần. Kiểm tra key khớp payload, ID, loại event và version. Với `LessonCompleted`, kiểm tra thêm `0 < completedCount <= totalLessons`.

## 5. Lộ trình triển khai

### M0 · Khởi tạo project và hạ tầng

- [ ] Tạo Maven Wrapper, POM cha và hai module MVP. Cấu hình format, health check, Compose hạ tầng, Compose ứng dụng và script tạo/kiểm tra topic. Mỗi service có image, cấu hình môi trường và endpoint `/actuator/health` riêng. Tại M4 bổ sung hai module còn lại.
- [ ] Tạo database và role riêng cho từng service có lưu trữ. Test tài khoản của service này không kết nối được database của service khác. Chạy migration và seed fixture bằng đúng service sở hữu dữ liệu.
- [ ] Tạo `.avsc`, `.proto` và cấu hình generate Java khi build. Đăng ký schema theo subject `<topic>-value` trước khi app chạy. Tắt tự đăng ký ở runtime. Giữ được writer schema cũ để relay phát các dòng outbox cũ sau nâng cấp.
- [ ] Viết smoke test serialize → Kafka → deserialize qua Registry thật cho cả Avro và Protobuf. Kiểm tra key, headers, schema và giá trị đọc lại. Script khởi tạo chạy hai lần không thay đổi dữ liệu hiện có.

**Đạt khi** một máy sạch có JDK và Docker chạy được test trên một broker. CI báo lỗi nếu thiếu hạ tầng cần cho integration test.

### M1 · enrollment-service và polling outbox

- [ ] Trong một DB transaction, khóa enrollment, kiểm tra hoàn thành trùng, thêm completion, tăng version và ghi snapshot vào outbox. Không gọi Kafka hay Registry trong transaction này.
- [ ] Tạo `OutboxRelay` trong `enrollment-service`, chạy `@Scheduled(fixedDelayString = "${app.outbox.poll-delay:1s}")`. Chỉ bật scheduler trên một instance bằng `app.outbox.enabled`. Mỗi lượt lấy tối đa 50 dòng đến hạn, chỉ chọn version chưa phát nhỏ nhất của từng enrollment. Không vượt qua version đang chờ retry hoặc `FAILED` của cùng key.
- [ ] Đọc batch trong transaction ngắn, đóng transaction rồi gửi bằng `KafkaTemplate.send()`. Khi nhận ACK, đánh dấu `PUBLISHED` trong transaction mới. Nếu chưa nhận ACK, giữ nguyên event ID để retry. Không tạo tiến trình relay riêng.
- [ ] Cấu hình `acks=all`, `enable.idempotence=true`, `max.in.flight.requests.per.connection=5`, retries dương và `delivery.timeout.ms=120000`. Chờ future đủ lâu cho ngân sách gửi. Producer tự thử lại lỗi hạ tầng trong giới hạn này. Nếu vẫn thất bại, relay lên lịch lại sau 1, 2, 4… tối đa 60 giây, chuyển `FAILED` sau 10 lượt và cho phép chạy lại có kiểm soát.
- [ ] Log kết quả ACK gồm `eventId, key, topic, partition, offset`. Producer idempotency bảo vệ retry của client. Nếu relay chết sau ACK và gửi lại bằng lệnh send mới, Kafka vẫn có thể lưu thêm một record cùng event ID.

**Đạt khi** rollback DB không để lại outbox, hai PUT đồng thời chỉ tạo một completion, broker tạm ngừng làm tăng backlog và khi hồi phục thứ tự version của từng key vẫn đúng. Đối chiếu [cấu hình producer](https://kafka.apache.org/44/configuration/producer-configs/).

### M2 · progress-service, manual commit và blocking retry

- [ ] `progress-view-v1` dùng record listener, `enable.auto.commit=false`, `AckMode.MANUAL_IMMEDIATE`. Listener gọi bean `ProgressProjector.apply()` có DB transaction riêng. Thêm inbox và upsert snapshot trong một lần commit. Trùng event hoặc version cũ là kết quả xử lý hợp lệ.
- [ ] Chỉ gọi `acknowledge()` trên consumer thread sau khi service trả về thành công. Nếu DB rollback, ném lỗi cho container. Nếu chết giữa DB commit và offset commit, bản đọc lại bị inbox chặn. Đây là **at-least-once** với nghiệp vụ idempotent.
- [ ] Với lỗi DB tạm thời, dùng `DefaultErrorHandler` và exponential backoff 1, 2, 4 giây, tổng cộng tối đa 4 lần xử lý. Retry chặn luồng consumer, có thể ảnh hưởng các partition khác cùng luồng. Giữ tổng thời gian xử lý một poll và backoff dưới `max.poll.interval.ms`.
- [ ] Bytes sai định dạng hoặc payload sai nghiệp vụ đi thẳng đến `learning.progress.v1.view.dlt`. Lỗi Registry tạm thời cần retry. Bật `setFailIfSendResultIsError(true)` cho `DeadLetterPublishingRecoverer` và `commitRecovered=true` cho error handler. Nếu publish DLT lỗi, không bỏ qua record.

**Đạt khi** lỗi hai lần rồi thành công tạo đúng một thay đổi. Lỗi vĩnh viễn có bản ghi DLT. Gửi lại version 1 sau version 3 không làm giảm tiến độ. Xem [ack mode](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/message-listener-container.html) và [xử lý lỗi Spring Kafka](https://docs.spring.io/spring-kafka/reference/kafka/annotation-error-handling.html).

### M3 · Consumer group, offset, lag và replay

Dùng `group.protocol=consumer` và group ID riêng cho từng chức năng. Theo [giao thức rebalance mới](https://kafka.apache.org/44/operations/consumer-rebalance-protocol/), broker điều phối assignment, heartbeat interval và session timeout. Ghi lại consumer ID, partition được cấp/thu hồi và thời điểm rebalance.

| Bài thực hành | Thao tác | Dấu hiệu đạt |
| --- | --- | --- |
| Group coordinator và partition assignment | Chạy 1 → 2 → 4 instance `progress-service` cùng group, concurrency mỗi instance bằng 1, dùng cổng host riêng hoặc tự cấp. Giữ nguyên một `enrollment-service`. Dùng `kafka-consumer-groups.sh --describe` với `--state` và `--members --verbose` trong hai lần gọi riêng. | Xác định được coordinator, mỗi partition có đúng một chủ trong group ổn định. Với 3 partition và 4 consumer có ít nhất một consumer rảnh. Group khác đọc độc lập. |
| Heartbeat và polling | Dừng đột ngột một consumer rồi quan sát phân công lại. Lần khác, cố tình kéo dài xử lý quá `max.poll.interval.ms` trong lab. | So sánh mất heartbeat với consumer vẫn sống nhưng không gọi `poll()` đúng hạn. Các thành viên còn lại nhận việc sau rebalance. |
| Position và offset commit | Dùng consumer Java trong lab, tắt auto commit. Ghi `position(tp)`, `committed(tp)` và `endOffsets` sau poll, trước và sau commit. | Position là vị trí đọc tiếp, có thể đi trước offset đã commit. Xử lý xong offset 7 thì commit 8 nếu xử lý liên tục từ đầu. |
| Consumer lag | Tạm dừng group khi đã có offset, tạo dữ liệu nhiều key, khởi động lại và xem `--describe`. | Lag theo partition tăng rồi về 0. Với log thường, so sánh offset cuối có thể đọc với offset đã commit. Khoảng cách offset có thể khác số event thực phải xử lý. |
| Event replay | Tạo group mới `progress-rebuild-<runId>` với `earliest`, inbox riêng và bảng tạm. Dừng ghi trong lúc so sánh. | Dựng lại cùng version và số bài trong phạm vi dữ liệu còn lưu. Không reset group chính hay cấp lại badge. `earliest` chỉ áp dụng khi không có offset hợp lệ. |
| Auto commit và at-most-once | Dùng hai group tách biệt trên `lab.delivery.v1`. Một group bật auto commit, poll tiếp khi công việc cũ còn dở. Group kia tắt auto commit, poll từng record và `commitSync` trước xử lý. | Với group đầu, quan sát lúc offset tự tiến. Với group sau, dừng ngay sau commit rồi restart để thấy công việc bị bỏ qua. Auto commit tự nó không bảo đảm at-most-once. |

**Đạt khi** có script in ra bảng group, member, partition, position, committed, end và lag. Lấy position từ consumer đang chạy, thông tin group từ Admin API hoặc CLI. Lưu kết quả trước và sau mỗi thí nghiệm.

### M4 · completion-router và badge-service

- [ ] Bổ sung hai module Spring Boot độc lập. Khởi động router và badge với `auto.offset.reset=earliest` cho group mới để xử lý được dữ liệu MVP còn trong retention. Kiểm tra cả trường hợp router khởi động khi badge đang tắt.

**Luồng A — Exactly-once trong Kafka tại completion-router**

- [ ] Router dùng listener factory riêng với `KafkaTransactionManager`, transactional producer factory và `transactionIdPrefix` duy nhất cho từng instance. Không truy cập DB hay gọi dịch vụ ngoài trong listener.
- [ ] Với snapshot chưa đủ số bài, chỉ commit offset. Khi đủ, chuyển Avro thành Protobuf `CourseCompleted` rồi gửi bằng template dùng cùng producer factory với transaction manager. Container commit record đầu ra và offset đầu vào cùng nhau.
- [ ] Ép lỗi sau send, trước commit. Transaction bị abort và offset chưa tiến. Dùng `DefaultAfterRollbackProcessor` để đọc lại. Nếu hết retry, gửi router DLT và commit offset đã recover trong transaction Kafka mới. Nếu DLT lỗi, rollback.
- [ ] So sánh hai consumer `read_uncommitted` và `read_committed`. Consumer thứ hai chỉ thấy một đầu ra đã commit cho offset nguồn được xử lý lại. Hai offset khác nhau mang cùng event ID vẫn có thể tạo hai đầu ra.

**Luồng B — Non-blocking retry tại badge-service**

- [ ] `badge-v1` đọc `read_committed`. Dùng record listener không có Kafka container transaction và `@RetryableTopic` với 4 lần xử lý, delay 1, 2, 4 giây, hậu tố theo delay. Cấu hình tên khớp bảng topic, không tự tạo topic. Tách template chuyển tiếp bytes khỏi template giao dịch của router.
- [ ] Chèn lỗi tạm thời trước khi ghi badge. Event lỗi đi sang retry topic để event sau tiếp tục chạy. Kiểm tra gửi retry/DLT thành công trước khi bỏ qua offset nguồn. Không dựa vào thứ tự sau khi chuyển topic. Chỉ retry lỗi có thể phục hồi.
- [ ] Ghi inbox và badge trong cùng DB transaction. Dùng một định danh handler cho topic chính và mọi retry topic. Khi hết lượt, giữ record ở DLT để điều tra, không tự động đẩy lại vô hạn.
- [ ] Viết lệnh redrive theo DLT, partition và offset. Mặc định chỉ xem trước, chỉ gửi lại khi đã sửa nguyên nhân. Giữ ID, key, trace và bytes hợp lệ, bỏ header lập lịch retry cũ. Với lỗi dữ liệu, cần bản sửa đã kiểm tra. Đưa bản ghi vào topic riêng `lab.redrive.{view,router,badge}.v1` của đúng handler lỗi, dùng lại chính sách xử lý tương ứng để tránh kích hoạt các group đã thành công.

**Đạt khi** crash giữa send và commit không làm lộ kết quả đã abort cho badge. Khi gửi trùng event nguồn, DB vẫn có một huy hiệu. Chứng minh record tiếp theo xử lý được trong lúc record lỗi đợi retry. Dùng [Kafka transactions](https://docs.spring.io/spring-kafka/reference/kafka/transactions.html), [phạm vi exactly-once](https://docs.spring.io/spring-kafka/reference/kafka/exactly-once.html) và [giới hạn non-blocking retry](https://docs.spring.io/spring-kafka/reference/retrytopic.html) để rà soát cấu hình.

### M5 · Replication, leader election và khả năng chịu lỗi

Chạy riêng trên cụm `ha`. Dùng `kafka-topics.sh --describe` xem leader, replicas và ISR của từng partition. Dùng `kafka-metadata-quorum.sh describe --status` xem active controller và quorum metadata. Phân biệt controller quản lý metadata, broker làm group coordinator và leader của từng partition dữ liệu.

1. **Đo mốc ban đầu.** Chọn một partition của `learning.progress.v1`, xác định leader và hai follower. Chờ ISR đủ 3. Ghi liên tục các key mẫu, lưu danh sách record đã ACK. Follower sao chép log từ leader. `acks=all` đợi các replica trong ISR, còn min ISR đặt ngưỡng tối thiểu để ghi thành công.
2. **Dừng broker đang giữ leader.** Quan sát leader mới được bầu từ replica đủ điều kiện, ISR còn 2 sau khi ổn định. Nếu mất cả active controller, kiểm tra quorum bầu controller mới. Ghi nhận thời gian gián đoạn, producer retry và lag. Khôi phục nút rồi chờ ISR trở lại 3.
3. **Thử thiếu ISR có kiểm soát.** Tạo topic lab RF 3, min ISR 3. Dừng một follower, giữ hai controller hoạt động. Khi ISR còn 2, ghi với `acks=all` phải thất bại hoặc hết thời gian chờ. Không dừng hai nút của cụm ba controller vì sẽ mất cả quorum và khó xác định nguyên nhân. Khởi động lại và thử ghi sau khi đồng bộ.
4. **Đọc high watermark.** Dùng [KafkaConsumer.endOffsets](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html) ở `read_uncommitted` để lấy high watermark của partition dữ liệu, tức offset ngay sau phần log đã được xác nhận sao chép. Giữ một transaction mở trên topic lab, so sánh với last stable offset ở `read_committed`, rồi commit hoặc abort và đo lại.

**Đạt khi** đọc lại đủ mọi event đã ACK trước sự cố, chứng minh vẫn ghi được khi đủ ISR và từ chối ghi khi thiếu ISR. Lưu bảng trước, trong và sau sự cố gồm controller, leader, ISR, high watermark, ACK và lag.

### M6 · Schema evolution, retention và log compaction

| Bài thực hành | Cách làm | Điều kiện đạt |
| --- | --- | --- |
| Avro và Schema Registry | Đặt subject progress ở `FULL_TRANSITIVE`. V2 thêm `clientSource` kiểu `["null","string"]`, default `null`. Giữ fixture V1 và V2, kiểm tra bằng reader schema cụ thể. | **Backward** khi reader V2 đọc được V1. **Forward** khi reader V1 đọc được V2. **Full** khi cả hai chiều đều đạt. Kiểm tra transitive xét tất cả phiên bản trước. |
| Thay đổi không tương thích | Trên subject thử nghiệm, đổi `completedCount` từ Avro `int` thành `string`. Gọi API kiểm tra compatibility trước bước đăng ký. | CI chặn thay đổi. Registry đang chạy vẫn đọc được dữ liệu cũ. |
| Protobuf | Chọn `BACKWARD_TRANSITIVE` cho completed. Thêm trường optional với số mới, đánh dấu `reserved` cho số và tên đã bỏ. | Consumer mới đọc được fixture cũ. Test serialize/deserialize qua Registry và kiểm tra code sinh tự động. |
| Retention policy và log segment | Trên `lab.retention.v1` đặt `retention.ms=120000`, `segment.ms=30000`, `segment.bytes=1048576`. Ghi liên tục đủ để xoay nhiều segment. Quan sát log start offset và file segment. | Sau chu kỳ dọn dẹp, segment đóng đủ tuổi bị xóa, offset đầu tăng dù group chưa đọc. Không kỳ vọng từng record biến mất đúng giây thứ 120. |
| Log compaction và message ordering | Dùng một producer ghi `E1:v1, E2:v1, E1:v2, E1:v3` lên `lab.progress.latest.v1`, sau đó ghi tombstone cho E2 với value thực sự là `null`. Tạo thêm dữ liệu để đóng segment và quan sát cleaner. | Trước khi dọn, offset của E1 tăng trong cùng partition. Sau khi cleaner xử lý, dựng lại trạng thái từ đầu còn E1:v3 và không có E2. Có thể còn tombstone và khoảng trống offset. |

Compaction diễn ra bất đồng bộ. Đặt ngưỡng dọn thấp và segment nhỏ riêng cho lab. Khi kiểm tra, phân biệt trạng thái dựng lại bằng cách đọc lần lượt với bằng chứng vật lý rằng cleaner đã loại record cũ. Tham khảo [quy tắc tương thích schema](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html), [thiết kế log Kafka](https://kafka.apache.org/44/design/design/) và [cấu hình topic](https://kafka.apache.org/44/configuration/topic-configs/).

**Đạt khi** có test tự động cho cả hai định dạng và biên bản quan sát log trước/sau. Replay toàn bộ lịch sử chỉ khả thi khi dữ liệu còn được giữ. Với dữ liệu đã hết hạn, cần snapshot hoặc nguồn phục hồi khác.

## 6. Kiểm thử và tiêu chí hoàn thành

| Tầng | Kiểm thử bắt buộc |
| --- | --- |
| Unit và HTTP | Quy tắc hoàn thành, idempotent PUT, ánh xạ DTO/event, validation, lỗi 400/404, giới hạn retry. |
| PostgreSQL | Flyway trên DB rỗng, rollback outbox, tranh chấp cùng bài và khác bài, inbox trùng, nhận version đảo thứ tự. |
| Kafka và Registry | Testcontainers với broker KRaft thật, PostgreSQL và Registry. Kiểm tra routing theo key, restart, offset, lỗi bytes, retry, DLT, redrive, transaction abort và tương thích schema. |
| Đầu cuối | Chạy bốn tiến trình độc lập với E1/E2, tạo ít nhất 100 enrollment để quan sát phân phối partition và lag. Dừng service ghi sau ACK và dừng service đọc sau DB commit bằng điểm gây lỗi chỉ bật trong test. |
| Cô lập lỗi | Tắt `progress-service` rồi hoàn tất khóa học. PUT vẫn thành công và `badge-service` vẫn cấp huy hiệu. Bật lại service tiến độ và đợi lag về 0. Lặp lại với `badge-service` bị tắt, kiểm tra tiến độ và huy hiệu sau phục hồi. |
| Vận hành | Chạy M5 trên cụm ba nút riêng. Tách bài chờ cleaner ở M6 khỏi bộ test nhanh để tránh phụ thuộc thời gian dọn log. |

**Quan sát** — Log có cấu trúc với `service, instanceId, traceId, eventId, enrollmentId, version, groupId, topic, partition, offset, attempt, outcome`. Theo dõi số outbox pending/failed, tuổi dòng pending lâu nhất, thời gian publish, số duplicate/stale, retry, DLT, rebalance và lag theo group/partition. Tách độ trễ thời gian từ `occurredAt` khỏi khoảng cách offset. Không đưa UUID hoặc payload vào nhãn metric.

**Các lệnh cần hỗ trợ sau khi triển khai** — Đây là giao diện dự kiến của project, các script sẽ được tạo theo từng mốc.

```powershell
# Hạ tầng và hợp đồng sự kiện
$compose = @('-p', 'learntrack-local', '-f', 'infra/compose.local.yml', '-f', 'infra/compose.apps.yml')
docker compose -p learntrack-local -f infra/compose.local.yml up -d --wait
.\scripts\bootstrap.ps1 -Environment local

# MVP
.\mvnw.cmd -pl enrollment-service,progress-service -am clean verify
docker compose @compose up -d --build --wait enrollment-service progress-service
.\scripts\demo.ps1 -Mode Mvp

# Từ M4, bổ sung hai service còn lại
.\mvnw.cmd clean verify
docker compose @compose up -d --build --wait completion-router badge-service
.\scripts\demo.ps1 -Mode Full
.\scripts\inspect-groups.ps1

# Kiểm thử và triển khai lại riêng service tiến độ
.\mvnw.cmd -pl progress-service -am verify
docker compose @compose up -d --build --no-deps --wait progress-service
```

**Checklist bàn giao**

- [ ] M0–M2 chạy được từ máy sạch với đúng hai service. Có ví dụ request, kết quả mong đợi và hướng dẫn xem record theo key.
- [ ] Mỗi service build, test và restart được riêng. Khi chạy demo nhiều lần, script dùng fixture riêng cho từng lượt hoặc kiểm tra idempotency trên dữ liệu cũ, không tự xóa volume.
- [ ] M3–M4 có bằng chứng về offset, replay, retry, DLT và phạm vi exactly-once. Mỗi bài nêu cách tạo lỗi, cách khôi phục và kết quả quan sát được.
- [ ] M5–M6 có script chạy riêng, kiểm tra đang dùng cluster lab trước khi thay đổi tài nguyên, ghi lại kết quả và khôi phục các nút đã dừng.
- [ ] Build, format, ArchUnit và integration test đều đạt. README ghi rõ cách chạy, cách dừng giữ dữ liệu và cách phân biệt lỗi DB, broker, Registry và consumer.
