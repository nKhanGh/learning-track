# Kiểm thử LearnTrack

Chạy từ thư mục gốc với Java 21, Maven Wrapper, PowerShell 7 và Docker Linux containers. Lệnh đầu tiên dưới đây không cần Docker. Lần build đầu cần mạng để tải dependency.

| Mục đích | PowerShell | Phạm vi |
| --- | --- | --- |
| Phản hồi nhanh | `.\mvnw.cmd test "-DexcludedGroups=component"` | JUnit Jupiter, Mockito, định dạng sự kiện, ArchUnit |
| Chỉ chạy component | `.\mvnw.cmd test "-Dgroups=component"` | WireMock, wiring Kafka, Spring, PostgreSQL Testcontainers và MockMvc |
| Kiểm tra trước khi merge | `.\mvnw.cmd clean verify` | Tất cả test của reactor, Spotless, báo cáo và ngưỡng JaCoCo |
| Tổng hợp coverage | `.\scripts\coverage.ps1` | Năm module đã build bằng verify |
| HTTP và Kafka thật | `.\scripts\blackbox.ps1` | Tự đóng gói JAR, chạy stack tạm, Failsafe, DLT, dọn tài nguyên |
| Dùng lại JAR vừa verify | `.\scripts\blackbox.ps1 -SkipBuild` | Dùng khi code chưa đổi sau lượt build thành công |

Với Bash dùng `./mvnw` thay cho `.\mvnw.cmd` và chạy script qua `pwsh -File ./scripts/blackbox.ps1`. Compose cần hỗ trợ `!override` và `!reset`. Không chạy `clean` trong lúc stack tạm đang dùng JAR.

## Khi nào cần mock, stub hay thành phần thật?

- **Mockito** kiểm tra trực tiếp thứ tự gọi và những thao tác không được thực hiện. [ProgressListenerTest](../progress-service/src/test/java/com/khangdev/learntrack/progress/ProgressListenerTest.java) dùng `inOrder` kiểm tra gọi projector trước ACK, đồng thời yêu cầu không ACK khi DB hoặc codec ném lỗi. [CompletionListenerTest](../completion-router/src/test/java/com/khangdev/learntrack/router/CompletionListenerTest.java) dùng captor xem key, bytes, trace và ID qua hai lần gửi. [BadgeListenerTest](../badge-service/src/test/java/com/khangdev/learntrack/badge/BadgeListenerTest.java) mô phỏng hai lỗi trước khi gọi issuer.
- **Stub HTTP bằng WireMock** chạy server cổng ngẫu nhiên. [RegistryComponentTest](../contracts/src/test/java/com/khangdev/events/RegistryComponentTest.java) đưa serializer Confluent thật tới stub. Khi lookup trả ID 731, test kiểm tra magic byte, ID trên wire và số lần lookup. Khi Registry báo 40403, test yêu cầu client báo lỗi và không đăng ký schema mới. [EventValidationTest](../contracts/src/test/java/com/khangdev/events/EventValidationTest.java) kiểm tra riêng các snapshot sai nghiệp vụ dù vẫn serialize được.
- **PostgreSQL bằng Testcontainers** giúp kiểm tra transaction, unique index, `ON CONFLICT` và tranh chấp. [CompletionComponentTest](../enrollment-service/src/test/java/com/khangdev/learntrack/enrollment/CompletionComponentTest.java) đi từ MockMvc qua service và JPA tới polling outbox trên schema do Flyway tạo. Tắt scheduler để test gọi relay đúng thời điểm, dùng mock KafkaTemplate trả future thành công hoặc lỗi. Test đặt dòng đến hạn trực tiếp trong DB thay vì chờ backoff. Khi lần gửi thứ 10 lỗi, version sau cùng key bị giữ lại nhưng key khác vẫn publish.
- [CompletionDatabaseTest](../enrollment-service/src/test/java/com/khangdev/learntrack/enrollment/CompletionDatabaseTest.java) chạy hai transaction đồng thời. Với cùng bài học, hai request nhận cùng event ID. Với hai bài khác nhau, kết quả phải có đủ version 1 và 2. Trong test rollback, `EntityManager.flush()` đẩy thay đổi xuống PostgreSQL để `JdbcClient` đọc trực tiếp trước khi rollback. Flush chưa commit transaction.
- [ProgressDatabaseTest](../progress-service/src/test/java/com/khangdev/learntrack/progress/ProgressDatabaseTest.java) gây lỗi CHECK sau khi chèn inbox rồi thử lại cùng ID để chứng minh inbox cũng rollback. [BadgeDatabaseTest](../badge-service/src/test/java/com/khangdev/learntrack/badge/BadgeDatabaseTest.java) đồng thời giao hai bản sao, kiểm tra kết quả của hai giao dịch và GET của chủ sở hữu.
- [RouterWiringComponentTest](../completion-router/src/test/java/com/khangdev/learntrack/router/RouterWiringComponentTest.java) tạo Spring context nhưng không kết nối broker. Test này đã phát hiện factory không chọn bean recovery với kiểu generic cũ. Nó kiểm tra container thực sự dùng cùng transaction manager, producer factory và processor đã cấu hình.
- **Black-box** dùng [LearnTrackIT](../blackbox-tests/src/test/java/com/khangdev/blackbox/LearnTrackIT.java) với REST Assured, AssertJ và Awaitility. Module riêng không import entity, service hay contracts. Test chỉ quan sát HTTP. E1 hoàn thành ba bài với PUT lặp, E2 nhận hai PUT đồng thời, E3 nhận request lỗi trước lần ghi hợp lệ. UUID chưa từng đăng ký kiểm tra ranh giới đọc của ba API. Awaitility đợi trạng thái quan sát được và kiểm tra huy hiệu ổn định sau khi gửi lại PUT.
- **Kiểm tra hạ tầng** nằm ngoài bốn test HTTP. Script kiểm tra hai thay đổi schema với Registry thật, rồi gửi giá trị Avro hỏng có định danh riêng vào topic progress. Cả hai DLT phải đọc được cùng giá trị ở chế độ read_committed. Phép thử xác minh lỗi đi đúng nơi. Nó không đo độ trễ backoff chính xác hay chứng minh mọi cửa sổ crash đều an toàn.

## Cô lập và tái hiện lỗi

[blackbox.ps1](../scripts/blackbox.ps1) ghép [compose.blackbox.yml](../infra/compose.blackbox.yml) vào cấu hình ứng dụng. Mỗi lượt có project Compose ngẫu nhiên và volume mới. Chỉ công bố API và Registry trên loopback, cổng host được cấp tự động. Broker và DB nằm trong mạng riêng. Router abort một lần sau send, badge gặp hai lỗi tạm thời trước khi được phép ghi. Khi test lỗi, script in log trước bước dọn tài nguyên của project đó.

Để chạy đúng một test khi debug trên Windows, có thể dùng lệnh sau.

```powershell
.\mvnw.cmd -pl progress-service -am test "-Dtest=ProgressListenerTest" "-Dsurefire.failIfNoSpecifiedTests=false"
```

Kiểm tra log có dòng tên class và số test. Tham số cuối cho phép các module phụ thuộc không có class được chọn. Đừng dùng nó để bỏ qua lỗi thiếu test trong CI.

## Cách đọc kết quả

Maven Surefire ghi `<module>/target/surefire-reports/`. Failsafe ghi `blackbox-tests/target/failsafe-reports/`. Mở `target/site/jacoco/index.html` của từng module để xem dòng màu đỏ hoặc nhánh chưa đi qua. [GitHub Actions](../.github/workflows/verify.yml) chạy cả hai tầng, ghi bảng tổng hợp lên Summary và giữ báo cáo XML/HTML trong artifact `learntrack-test-reports`.

JaCoCo yêu cầu tối thiểu 85% line coverage và 75% branch coverage cho từng bundle có dữ liệu đo. Bảng tổng hợp cộng số dòng và nhánh thực thi rồi chia cho mẫu số tương ứng. Không lấy trung bình đơn giản tỷ lệ năm module. Phạm vi là code tự viết trong contracts và bốn service dưới JVM của Surefire, loại trừ các lớp sinh bởi Avro và protoc. Kafka CLI và tiến trình trong Docker không được gắn agent. Bộ black-box có kết quả riêng. Độ phủ nhánh không thể phản ánh mọi thứ tự xử lý giữa hai consumer hoặc mọi lỗi mạng.
