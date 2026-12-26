# Kafka trong LearnTrack · Từ một lần bấm hoàn thành đến một huy hiệu

Đọc cùng [hướng dẫn chạy](../README.md) và [các thí nghiệm](LABS.md). Các số partition và offset trong ví dụ là số đo của một lần chạy. Lần chạy khác có thể cho số khác. Mỗi đề mục bên dưới giải thích một khái niệm, điểm tương ứng trong code và cách nhận ra điều gì đã xảy ra.

## Trước khi đọc code

Hãy theo dõi E1 làm xong L1, bấm lại L1, sau đó làm L3 và L2. Gọi mã của ba event lần lượt là A, B, C. Version được tính theo lượt đăng ký, nên hai học viên cùng học một khóa có thể cùng ở version 1.

| Bước | DB ghi sau PUT | Event gửi trực tiếp | Bảng tiến độ sau khi bắt kịp | Router |
| --- | --- | --- | --- | --- |
| E1 hoàn thành L1 | 1/3 v1 | A | 1/3 v1 | Chỉ commit offset |
| E1 gửi lại L1 | 1/3 v1 | Không có | 1/3 v1 | Không có record mới |
| E1 hoàn thành L3 | 2/3 v2 | B | 2/3 v2 | Chỉ commit offset |
| E1 hoàn thành L2 | 3/3 v3 | C | 3/3 v3 | Gửi CourseCompleted D với sourceEventId bằng C |

**Ba thời điểm khác nhau**. Với PUT mới, broker ACK trước, PostgreSQL commit sau rồi API mới trả `201`. Cả hai group có thể đọc ngay khi record đã khả dụng trên Kafka, kể cả trước khi PUT trả về. Offset commit của mỗi group phản ánh tiến độ riêng. Lúc badge đã cấp xong, bảng progress vẫn có thể ở 2/3.

<a id="jpa"></a>

### JPA bảo vệ dữ liệu khi nhiều request cùng đến như thế nào?

Giả sử E1 đang ở 0/3 và hai tab cùng gửi PUT. [EnrollmentRepository.lockForCompletion](../enrollment-service/src/main/java/com/khangdev/learntrack/enrollment/EnrollmentRepository.java) kiểm tra bài học thuộc đúng khóa và lấy khóa ghi `PESSIMISTIC_WRITE` trên enrollment. Tab thứ hai phải chờ giao dịch thứ nhất kết thúc.

- Nếu cùng bài, sau khi tab thứ nhất commit, tab thứ hai tìm thấy [LessonCompletion](../enrollment-service/src/main/java/com/khangdev/learntrack/enrollment/LessonCompletion.java) theo khóa ghép `(enrollmentId, lessonId)`. API trả lại snapshot cũ, kể cả khi tiến độ hiện tại đã cao hơn.
- Nếu khác bài, tab thứ hai đọc số đếm mới. [Enrollment.complete](../enrollment-service/src/main/java/com/khangdev/learntrack/enrollment/Enrollment.java) tăng số bài đã học và version. Hibernate theo dõi entity trong transaction và ghi thay đổi khi flush. Trường `version` là số thứ tự sự kiện do nghiệp vụ cấp. Khóa ghi đảm nhiệm việc tuần tự hóa.
- `EntityManager.persist` thêm snapshot. `flush()` đẩy các thay đổi xuống PostgreSQL để phát hiện sớm lỗi ràng buộc. Transaction vẫn mở và giữ khóa trong lúc gửi Kafka. Nếu không xác nhận được lần gửi thì service ném `PublishFailure` để rollback trước khi controller trả `503`.

Ở phía đọc, [ProgressRepository](../progress-service/src/main/java/com/khangdev/learntrack/progress/ProgressRepository.java) và [BadgeRepository](../badge-service/src/main/java/com/khangdev/learntrack/badge/BadgeRepository.java) dùng truy vấn Spring Data để lấy entity rồi service chuyển sang DTO. Khi ghi, `@NativeQuery` dùng `ON CONFLICT` để PostgreSQL kiểm tra và ghi trong cùng câu lệnh. Khóa inbox chặn cùng event ID. Điều kiện version chặn snapshot cũ, còn khóa ghép của badge chặn hai event ID khác nhau cùng cấp một loại huy hiệu cho E1.

### Bắt đầu từ các lớp nào?

1. [CompletionController](../enrollment-service/src/main/java/com/khangdev/learntrack/enrollment/CompletionController.java) chuyển hai UUID sang [CompletionService](../enrollment-service/src/main/java/com/khangdev/learntrack/enrollment/CompletionService.java). Service khóa dòng, tìm lần hoàn thành cũ, tăng version và gọi `send` ngay trong cùng request.
2. [EventCodec](../contracts/src/main/java/com/khangdev/events/EventCodec.java) mã hóa snapshot thành bytes có thông tin schema. Tên topic tập trung ở [Topics](../contracts/src/main/java/com/khangdev/events/Topics.java).
3. [ProgressListener](../progress-service/src/main/java/com/khangdev/learntrack/progress/ProgressListener.java) chuyển bytes cho codec rồi gọi [ProgressProjector](../progress-service/src/main/java/com/khangdev/learntrack/progress/ProgressProjector.java). [ProgressController](../progress-service/src/main/java/com/khangdev/learntrack/progress/ProgressController.java) đọc đúng bảng vừa cập nhật.
4. Cùng lúc, [CompletionListener](../completion-router/src/main/java/com/khangdev/learntrack/router/CompletionListener.java) cũng nhận event. [CompletionMapper](../completion-router/src/main/java/com/khangdev/learntrack/router/CompletionMapper.java) chỉ sinh đầu ra khi số bài hoàn thành bằng tổng số bài.
5. [BadgeListener](../badge-service/src/main/java/com/khangdev/learntrack/badge/BadgeListener.java) đọc output đã commit, [BadgeIssuer](../badge-service/src/main/java/com/khangdev/learntrack/badge/BadgeIssuer.java) ghi huy hiệu, [BadgeController](../badge-service/src/main/java/com/khangdev/learntrack/badge/BadgeController.java) trả nó cho client.

## I. Kafka Fundamentals

### 01. Producer · Bên ghi record

Producer biết địa chỉ khởi đầu qua `bootstrap.servers`. Nó lấy metadata để tìm leader của partition cần ghi, gom bản ghi thành batch và gửi qua mạng. Một lần gọi `send` trả về future trước khi broker xác nhận. Nếu chỉ log ngay sau lệnh gọi, ta có thể báo thành công khi request vẫn đang trên đường đi.

<a id="direct-send"></a>

Trong [CompletionService.send](../enrollment-service/src/main/java/com/khangdev/learntrack/enrollment/CompletionService.java), `kafkaTemplate.send(record)` trả về một `CompletableFuture`. Gọi `.get(20, TimeUnit.SECONDS)` để đợi xác nhận theo [hướng dẫn Spring Kafka](https://docs.spring.io/spring-kafka/reference/kafka/sending-messages.html). Log ACK chứa topic, partition, offset, trace ID và event ID. Đây là producer thông thường. Router có transaction Kafka riêng.

| Tình huống | Kết quả quan sát được |
| --- | --- |
| PUT trùng sau khi commit | Trả `200` và snapshot cũ, không gọi producer. |
| Flush JPA lỗi trước khi gửi | Transaction rollback, chưa có lệnh send. |
| ISR thấp hơn ngưỡng trước khi ghi | Producer thử lại lỗi tạm thời. Nếu hết thời gian, API trả `503 PUBLISH_UNCONFIRMED`, DB rollback. |
| ACK thành công và DB commit | API trả `201`. Consumer có thể vẫn đang xử lý. |
| Broker ghi được nhưng phản hồi thất lạc | Khi không nhận được xác nhận, API có thể trả `503` dù Kafka đã lưu record. |
| ACK thành công rồi DB commit lỗi hoặc tiến trình chết | Kafka vẫn có record, DB có thể chưa ghi. Cần đối chiếu log ACK, event ID và dữ liệu nghiệp vụ. |

PostgreSQL và Kafka có hai lần ghi độc lập. [Spring Kafka mô tả giới hạn khi phối hợp transaction](https://docs.spring.io/spring-kafka/reference/kafka/transactions.html). Trên luồng này chỉ JPA mở transaction. Client có thể thử lại cùng PUT sau lỗi, nhưng nếu DB đã rollback, lần thử mới sẽ sinh event ID mới. Inbox chỉ chặn được cùng ID. Hai snapshot cùng version được lọc ở progress và khóa nghiệp vụ bảo vệ badge, song những cơ chế này không thu hồi được một sự kiện phát nhầm. Việc đợi ACK còn giữ kết nối DB và khóa của enrollment lâu hơn khi mạng chậm.

### 02. Consumer · Bên đọc record

Consumer lấy dữ liệu theo partition và vị trí hiện tại. Nó có thể xử lý, bỏ qua có chủ ý hoặc báo lỗi. Spring Kafka tạo listener container, quản lý vòng poll và gọi method gắn `@KafkaListener`. Trong code ứng dụng, đối số `ConsumerRecord<String, byte[]>` cho phép đọc cả payload, key, partition và headers.

Progress cần từng snapshot. Router chỉ cần snapshot cuối. Cả hai nhận A, B, C rồi tự quyết định xử lý. Badge chỉ đăng ký topic đầu ra. Việc bật thêm consumer có thể thay đổi số lần nghiệp vụ được gọi tùy group ID, xem mục 14.

### 03. Broker · Tiến trình lưu và phục vụ log

Broker nhận produce request, lưu partition trên đĩa, phục vụ fetch request và sao chép dữ liệu với broker khác. Ở local, `kafka1` lắng nghe bên trong mạng Docker tại `kafka1:29092`. Java chạy từ host kết nối `127.0.0.1:19092`.

Điểm dễ sai là `advertised.listeners`. Bootstrap ban đầu có thể thành công nhưng sau đó client dùng địa chỉ trong metadata. Trả về `localhost` cho client trong container sẽ khiến nó gọi chính container của mình. Xem [cấu hình local](../infra/compose.local.yml).

### 04. Cluster · Cụm Kafka

Một hay nhiều broker cùng chia sẻ cluster ID và metadata tạo thành cluster. Cụm local một node đủ để học topic, group, transaction và DLT. Cụm [HA](../infra/compose.ha.yml) có ba node để quan sát thay đổi leader và ISR. Hai cụm dùng ID và volume khác nhau, không tự chia sẻ topic, schema hoặc offset.

Ba container trên cùng laptop có thể chịu sự cố một tiến trình. Mất cả Docker Desktop hoặc ổ đĩa vẫn có thể khiến cả ba dừng. Đó là giới hạn của mô hình thí nghiệm.

### 05. Topic · Phân loại dữ liệu

`learning.progress.v1` chứa snapshot sau mỗi bài học. `learning.completed.v1` chứa sự kiện hoàn thành khóa. Hai loại có nhịp phát, định dạng và mục đích khác nhau. Tên mô tả điều đã xảy ra để các hệ thống mới có thể đọc lại mà producer không cần biết họ là ai.

Trong [Lab](../kafka-lab/src/main/java/com/khangdev/lab/Lab.java), `bootstrap` tạo topic, cấu hình số partition, RF, retention và min ISR. Broker tắt auto-create. Khi gõ sai tên, ứng dụng cần báo lỗi thay vì âm thầm ghi vào topic khác có cấu hình mặc định. Bootstrap bỏ qua topic sẵn có, do đó đổi config trong code không tự cập nhật topic đã tạo.

### 06. Partition · Đơn vị song song và thứ tự

Mỗi topic ở đây có ba partition đánh số 0, 1, 2. Mỗi partition là một log có thứ tự riêng. Leader của các partition có thể nằm trên các broker khác nhau. Khi group đang ổn định, một partition thuộc một member của group consumer thông thường.

Một enrollment hoạt động rất mạnh có thể gây lệch tải vào một partition. Tăng số consumer không chia nhỏ luồng của một key. Với ba partition, member thứ tư không nhận công việc từ topic này. Nếu muốn tăng partition, cân nhắc key cũ có thể chuyển vị trí khi số partition thay đổi.

### 07. Event · Sự kiện nghiệp vụ

`LessonCompleted` khẳng định tại `occurredAt`, học viên hoàn tất bài xác định. Ngược lại, PUT là yêu cầu hệ thống làm việc và có thể bị từ chối. Chỉ khi kiểm tra hợp lệ và chưa ghi lần nào thì `CompletionService` mới tạo UUID event.

Snapshot mang cả `completedCount`, `totalLessons` và `version`. Khi nhận v3 trước v2, progress vẫn dựng được trạng thái 3/3 mà không cần gọi API enrollment. Nếu value chỉ mang lệnh tăng 1, bỏ qua v2 sẽ làm sai số đếm. Đây là lý do thiết kế snapshot quyết định cách xử lý event đến trễ.

### 08. Message / Record · Một lần ghi cụ thể

Nếu redrive cùng event A, record nguồn và record phát lại nằm ở hai vị trí khác nhau nhưng có thể cùng `eventId`. Nếu chỉ chống trùng bằng offset, nghiệp vụ có thể chạy hai lần.

Một record có key, value, timestamp và headers. Khi đọc, client còn biết topic, partition và offset. Một record chuyển sang retry topic có vị trí mới. Giữ event ID xuyên suốt giúp liên kết các lần phát.

### 09. Message Key · Chọn phạm vi cần giữ thứ tự

`EventCodec.record` nhận key là enrollment UUID dạng chuỗi. `StringSerializer` chuyển thành bytes. Khi không chỉ định partition, với cấu hình mặc định và key hiện diện, producer dùng hash của bytes key để chọn partition. Vì A, B và C cùng E1 nên cùng đi vào partition 2 trong lần đo.

Nếu dùng event ID ngẫu nhiên làm key, các version có thể tới nhiều partition. Nếu dùng course ID, học viên của một khóa phổ biến cùng đổ vào một partition. Enrollment ID cân bằng nhu cầu song song và thứ tự. `EventCodec.validate` còn so sánh key với enrollment trong value để phát hiện gửi nhầm.

### 10. Message Value · Dữ liệu thực tế

`CompletionService` tạo `LessonCompleted` từ snapshot, rồi `EventCodec.encode` dùng Avro serializer để tạo bytes trước khi gọi `send`. CLI `replay` dùng cùng codec để đọc lại tiến độ.

Độ dài value không phải số trường. Ví dụ output Protobuf của E1 trong lần chạy thử dài 192 byte, gồm thông tin wire format. Value null trên topic compact có ý nghĩa xóa key, xem mục 63.

### 11. Message Headers · Metadata đi cùng record

`traceId` dùng tìm nhật ký xuyên service, `correlationId` liên kết chuỗi event với event khởi đầu và `eventType` mô tả loại event. Header Kafka là bytes và có thể có nhiều giá trị cùng tên. `EventCodec.header` đọc giá trị cuối bằng UTF-8, có fallback khi header vắng mặt.

Router giữ trace, thay eventType thành `CourseCompleted` và tạo ID output mới. ID nguồn nằm trong payload. Khi redrive, CLI chỉ dựng lại header cần thiết, không mang theo lịch chờ retry cũ. Không dùng trace ID làm khóa chống trùng vì mỗi HTTP request có thể mang trace khác nhau.

### 12. Offset · Vị trí cục bộ

Offset tăng trong một partition. `progress-2@7` và `progress-1@7` là hai vị trí độc lập. Offset 7 cũng không nhất thiết là event nghiệp vụ thứ tám do compaction, transaction marker hoặc bản ghi đã abort.

Với một record ở offset 7, nếu mọi record trước đã xử lý, lưu offset 8 để lần sau tiếp tục. Commit lại 7 dẫn tới đọc lại 7. Ví dụ thực tế sau rollback, consumer thấy offset 0 và 2 khi đọc uncommitted. Offset 1 bị dùng cho thông tin điều khiển transaction.

### 13. Append-only Log · Vì sao đọc lại được

Producer nối thêm dữ liệu ở đuôi. Cập nhật tiến độ từ 1/3 lên 2/3 tạo record mới. Xử lý thành công không xóa dữ liệu trên broker. Từng group giữ con trỏ riêng, vì vậy badge dừng không ngăn progress tiếp tục.

Khả năng đọc lại có giới hạn do retention và compaction. Hãy phân biệt thao tác ghi nối tiếp với công việc dọn segment diễn ra sau đó. Xem [thiết kế lưu trữ và replication của Kafka](https://kafka.apache.org/44/design/design/).

## II. Consumer Management

### 14. Consumer Group · Cùng làm một việc

Các instance progress dùng chung `progress-view-v1`. Một instance có thể xử lý cả ba partition, nhiều instance chia nhau chúng. Nếu chạy thêm consumer để làm báo cáo mà dùng cùng group, báo cáo sẽ lấy bớt partition và bảng tiến độ mất một phần dữ liệu. Hãy tạo group riêng khi cần một bản đọc độc lập.

Router dùng `completion-router-v1`. Cả hai group đọc cùng log nên việc gửi một event không cần sao chép thủ công vào hai topic. Khi một group chậm, group còn lại vẫn tiếp tục nếu broker và các tài nguyên chung còn đủ khả năng phục vụ.

### 15. Group ID · Tên lưu tiến độ

Một commit gắn với bộ group ID, topic và partition. `ProgressListener` có hai annotation, một đọc progress, một đọc topic phục hồi với group `progress-redrive-v1`. Hai đường vào dùng chung handler inbox `progress`, nên redrive một event đã thành công sẽ bị chặn.

Thay group ID khi deploy tương đương tạo danh tính đọc khác nếu ID chưa tồn tại. Dùng `earliest` sẽ đọc từ phần còn giữ, có thể tạo tải lớn. `auto.offset.reset` chỉ dùng khi thiếu offset hợp lệ. Sửa thành earliest rồi restart một group đã commit thường không replay gì.

### 16. Group Coordinator · Ai quản lý group?

Client tìm một broker làm coordinator cho group. Broker này theo dõi membership, heartbeat, assignment và xử lý offset commit. Trạng thái group được Kafka lưu trong topic nội bộ `__consumer_offsets`. Coordinator của group có thể khác leader của partition đang đọc và khác active controller của KRaft.

Chạy `scripts/inspect-groups.ps1`. Phần `--state` cho biết coordinator, chiến lược, trạng thái và số member. Trong lần chạy local, coordinator là broker 1. Khi nó mất kết nối, client cần tìm lại coordinator, nên có thể thấy commit tạm thời thất bại.

### 17. Partition Assignment · Chia việc cho member

Các consumer của ứng dụng dùng subscribe qua listener container và `group.protocol=consumer`. Với [giao thức consumer hiện đại](https://kafka.apache.org/44/operations/consumer-rebalance-protocol/), phía broker tính assignment. Trên cụm thử nghiệm, CLI hiển thị assignor `uniform`. Dùng `--members --verbose` để so sánh current với target assignment khi group thay đổi.

Kết quả scale bốn instance trên ba partition là 1, 1, 1, 0. Một member rảnh vẫn hợp lệ. CLI replay dùng `assign` thủ công cho tất cả partition thay vì tham gia chia việc. Đây là cách đọc một ảnh chụp riêng để so sánh mà không gây rebalance group nghiệp vụ.

### 18. Consumer Position · Con trỏ đọc trong bộ nhớ

Ví dụ poll trả về offset 5 đến 9. Position có thể đã là 10 ngay khi ứng dụng mới bắt đầu xử lý 5. Nếu ứng dụng chết, position trong bộ nhớ mất. Broker chỉ biết offset đã commit. Vì vậy không dùng position để kết luận rằng DB đã ghi thành công.

Trong `Records.position`, CLI lấy `c.position(tp)` trực tiếp từ consumer đang chạy. Lệnh mô tả group từ máy khác chỉ biết committed offset, không đo được mọi vị trí trong bộ nhớ của từng ứng dụng. [KafkaConsumer Javadoc](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html) mô tả hai loại vị trí này.

### 19. Offset Commit · Điểm tiếp tục sau restart

Commit ghi lại offset tiếp theo group muốn đọc. Một commit không xác nhận nội dung trong PostgreSQL. Nếu commit trước khi ghi dữ liệu rồi mất điện, lần sau có thể đi qua một việc chưa làm. Nếu commit sau DB, một số record có thể tới lần nữa.

Ở progress, chọn trường hợp sau rồi thiết kế inbox chống trùng. Ở router, output và offset ở cùng Kafka cluster nên có thể commit cùng transaction. Ở badge, Spring quản lý commit khi listener thành công hoặc khi việc chuyển sang retry/DLT đã thành công theo cấu hình xử lý lỗi.

### 20. Auto Commit · Khi client tự lưu vị trí

`enable.auto.commit=true` cho phép client cập nhật offset định kỳ. Client không biết tác vụ bạn đã giao cho thread khác có thực sự xong hay chưa. Poll tiếp trong khi việc của poll trước còn dang dở khiến committed offset có thể tiến quá sớm.

Thử `java -jar $lab delivery auto`. CLI dùng group riêng, interval 500 ms, trì hoãn rồi tiếp tục poll. Lần đo cho thấy position 1, committed 1 và lag 0 khi công việc vẫn đánh dấu unfinished. Đây là minh họa có chủ đích. Các service nghiệp vụ tắt auto commit của Kafka client.

### 21. Manual Commit · Ứng dụng chọn thời điểm

`ProgressListener.consume` gọi `projector.apply(event)` rồi mới gọi `ack.acknowledge()`. Projector là một Spring bean khác có phương thức public `@Transactional`. Proxy hoàn tất transaction khi trả control về listener. Nếu commit DB lỗi, code không đến dòng acknowledge.

`MANUAL_IMMEDIATE` thực hiện commit ngay khi acknowledge được gọi trên consumer thread. Đẩy việc sang executor rồi gọi ack từ thread tùy ý sẽ thay đổi giả định này. Ở CLI, `delivery manual` dùng `commitSync()` sau khi xử lý toàn bộ batch. Xem [các chế độ ack của Spring Kafka](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/message-listener-container.html).

### 22. Rebalancing · Khi thành viên thay đổi

Một member mới vào group, member rời đi, mất heartbeat hoặc số partition thay đổi có thể dẫn đến phân công lại. Thu hồi quyền sở hữu partition trong lúc DB vừa commit nhưng offset chưa kịp commit là một nguồn phát sinh duplicate.

Giao thức mới cho phép chuyển dần assignment. Không nên giả định mọi partition của mọi consumer đều dừng cùng lúc. Kiểm tra `CURRENT-EPOCH`, `TARGET-EPOCH` và partition được gán. Nếu hệ thống liên tục rebalance, xem lịch restart container, thời gian xử lý mỗi poll và kết nối broker.

### 23. Heartbeat · Consumer còn sống không?

Heartbeat báo hiệu membership cho coordinator. Khi không nhận tín hiệu trong session timeout, coordinator có thể giải phóng partition. Giao thức `consumer` để broker quản lý `group.consumer.heartbeat.interval.ms` và `group.consumer.session.timeout.ms`. Đừng áp các tùy chỉnh heartbeat của giao thức classic một cách máy móc.

Một thread xử lý nghiệp vụ có thể bị kẹt trong khi cơ chế heartbeat vẫn hoạt động. Vì vậy Kafka còn theo dõi thời gian giữa hai lần poll. Dừng container nhẹ nhàng có thể gửi thông báo rời group ngay, rất khác tình huống mất hẳn kết nối.

### 24. Polling · Lấy dữ liệu và giới hạn thời gian

Spring thay ta gọi `poll`, giải mã cơ bản và chuyển từng record cho listener. `max.poll.records=10` giới hạn số record trả cho ứng dụng mỗi lượt, không giới hạn tuyệt đối số bytes mạng hay các batch đã cache. `max.poll.interval.ms` giới hạn khoảng cách giữa các poll.

Nếu xử lý 10 record, mỗi record tốn 2 giây, một lượt có thể mất 20 giây trước khi tính mạng và retry. Cần tính cả thời gian DB chậm, timeout và backoff. Giảm batch, giới hạn timeout hoặc tách công việc dài giúp tránh bị thu hồi partition.

### 25. Consumer Lag · Đọc chậm bao nhiêu?

Với log không có khoảng trống, có thể tính gần đúng `lag = endOffset - committedOffset`. End 120 và commit 110 nghĩa là cách 10 vị trí. Trên log compact hoặc transactional có control marker và record không hiển thị nên con số này không luôn bằng số công việc. Offset thiếu thường được CLI biểu diễn bằng dấu gạch ngang.

Trong lần scale, ba partition có cặp committed/end là 99/99, 93/93 và 117/117. Cả ba lag 0. Tuy vậy một huy hiệu vẫn có thể đang ở retry topic hoặc DLT. Cần kiểm tra thêm lag của group retry, độ tuổi event và kết quả nghiệp vụ.

### 26. Event Replay · Dựng lại từ dữ liệu còn giữ

`java -jar $lab replay` dùng consumer riêng, gán tất cả partition, seek về beginning, chụp end tại lúc bắt đầu và đọc đến mốc đó. `Records.inspect` bỏ event ID trùng và giữ version cao nhất của mỗi enrollment trong bộ nhớ. Lệnh không commit vào group chính, không ghi DB và không cấp lại huy hiệu.

Thử so sánh output với GET progress khi ngừng phát event mới. Nếu một enrollment đã hết retention hoàn toàn, CLI không thể tự đoán trạng thái. Vì record là snapshot, chỉ cần một version mới nhất còn giữ vẫn đủ dựng số bài tương ứng. Với event dạng delta, mất một đoạn lịch sử có thể khiến phép cộng sai vĩnh viễn.

## III. Replication và KRaft

### 27. Replication · Giữ nhiều bản sao của log

Mỗi partition có danh sách replica trên các broker. Khi ghi, producer gửi đến leader, các follower fetch phần log mới từ leader. Replication giúp chuyển quyền phục vụ khi một replica không dùng được. Mỗi replica có bản dữ liệu cục bộ và log end riêng.

Tạo thêm consumer group chỉ tạo cách đọc khác. Nó không tạo thêm bản sao log để chống mất đĩa. Cũng cần backup nếu cần khôi phục khi xóa topic hoặc dữ liệu quá hạn, vì thao tác xóa có thể áp dụng trên cả cụm.

### 28. Replication Factor · Số bản sao gồm cả leader

RF 3 có một leader và hai follower. Topic ba partition RF 3 có chín replica trải trên ba broker. Dung lượng thô cho 10 GB dữ liệu chưa tính chỉ mục sẽ xấp xỉ 30 GB nếu RF 3 và điều kiện nén như nhau.

Local dùng RF 1 và min ISR 1. HA dùng RF 3 và min ISR 2, riêng `lab.isr.v1` yêu cầu cả ba. Để transaction và commit offset hoạt động, cả topic nội bộ của transaction và consumer group cũng phải cấu hình RF phù hợp. Registry còn dùng `_schemas`.

### 29. Leader · Replica tiếp nhận ghi

Leader chịu trách nhiệm thứ tự ghi của một partition. Cùng một broker có thể làm leader cho partition 0 và follower của partition 1. Producer lấy metadata để chọn đúng broker, không cần hardcode địa chỉ leader trong Java.

Lần đo trên HA, `lab.delivery.v1` partition 0 có leader 3. Sau khi dừng broker 3, leader là 1. Event ghi sau đó nhận ACK ở offset 1. Khởi động lại broker 3 không đồng nghĩa nó lập tức lấy lại vai trò leader.

### 30. Follower · Replica theo sau

Follower fetch dữ liệu và ghi vào log riêng. Khoảng cách giữa log end của leader và follower có thể tăng tạm thời khi mạng hoặc đĩa chậm. Nếu follower tụt quá xa theo tiêu chí của Kafka, nó bị đưa ra khỏi ISR.

Khi bật lại broker 3, phải đợi nó bắt kịp trước khi kết luận cluster đã phục hồi. Kiểm tra cột `Isr` thay vì chỉ nhìn container đang chạy. Một broker có thể lên tiến trình nhưng chưa đồng bộ dữ liệu.

### 31. ISR · In-Sync Replicas

ISR là tập replica đang đủ đồng bộ, gồm leader. Danh sách replicas được gán có thể giữ nguyên `3,1,2` trong khi ISR chỉ còn `1,2`. Với `acks=all`, Kafka cần xác nhận theo tập ISR hiện hành và yêu cầu min ISR được thỏa mãn.

`min.insync.replicas=2` không có nghĩa chỉ chờ đúng hai broker nếu cả ba còn trong ISR. Nó quy định ngưỡng tối thiểu để ghi an toàn với acks all. Khi chỉ còn hai ISR, topic min 2 có thể ghi, topic min 3 không thể xác nhận thành công. Xem [cấu hình topic](https://kafka.apache.org/44/configuration/topic-configs/).

### 32. Leader Election · Chuyển quyền khi leader mất

Controller theo dõi trạng thái broker và chọn replica đủ điều kiện khi cần leader mới. Client có metadata cũ có thể gặp lỗi tạm thời, refresh metadata rồi gửi lại. Vì vậy một request có thể chậm dù cuối cùng thành công.

Dừng leader và theo dõi `--describe`. Kiểm tra lại mọi offset từng ACK bằng consumer. Việc chỉ nhìn tên leader mới không chứng minh được dữ liệu cũ còn đọc được. Bài đo đọc lại đủ offset 0, 1, 2 trước, trong và sau sự cố.

### 33. Controller · Điều phối metadata

Active controller quản lý thay đổi metadata như topic, phân công replica, trạng thái broker và leader. Nó không nhận từng PUT hay xử lý từng lesson. Group coordinator quản lý thành viên và offset, partition leader quản lý log dữ liệu. Một node local kiêm nhiều vai nên rất dễ nhầm.

`kafka-metadata-quorum.sh ... describe --status` cho thông tin quorum, còn `kafka-topics.sh ... --describe` cho leader và ISR của partition. Không suy ra controller chỉ bằng cách nhìn leader của topic nghiệp vụ.

### 34. KRaft · Đồng thuận cho metadata Kafka

KRaft lưu và thống nhất metadata thông qua quorum controller. Trong cụm ba controller, hai node còn sống có thể tạo đa số. Mất hai controller sẽ ảnh hưởng khả năng quản lý metadata và bầu leader. RF và min ISR của topic là một điều kiện khác.

Trong Compose, `KAFKA_PROCESS_ROLES=broker,controller` giúp giảm số container. Các node có node ID khác nhau, cùng cluster ID và cấu hình quorum. Dự án không dùng ZooKeeper. [Tài liệu KRaft](https://kafka.apache.org/44/operations/kraft/) giải thích vai trò và giới hạn của chế độ kết hợp.

### 35. High Watermark · Ranh giới dữ liệu đã sao chép

Xem offset theo dạng ranh giới loại trừ. Nếu phần log đã xác nhận kết thúc ở offset 7 thì HW là 8. Leader có thể có dữ liệu ở đuôi chưa được xác nhận. Consumer thông thường không đọc qua HW. HW khác với offset một group đã commit.

`Records.watermark` mở transaction trên partition 1, ghi một record và giữ nó chưa commit. `endOffsets` ở `read_uncommitted` trả HW, ở `read_committed` trả last stable offset (LSO), bị chặn tại transaction đang mở sớm nhất. Lần chạy trên partition rỗng cho HW 1, LSO 0. Sau abort, cả hai bằng 2 vì có thêm marker. Consumer read_committed vẫn không được record nghiệp vụ nào từ transaction bị hủy.

### 36. Fault Tolerance · Chịu lỗi trong phạm vi giả định

Với RF 3, ba ISR ban đầu, acks all và min ISR 2, mất một broker vẫn còn hai bản đồng bộ, đủ để hệ thống tiếp tục trong kịch bản đã thử. Nếu trước đó một follower đã tụt lại, mất thêm một broker có thể làm ghi tạm dừng.

Replication bảo vệ bản ghi đã vào Kafka. Producer retry khi gặp lỗi tạm thời, inbox bảo vệ lúc consumer nhận lại cùng event. Kafka không thể khôi phục một event chưa được ứng dụng gửi.

### 37. High Availability · Khả năng tiếp tục phục vụ

Khi Kafka dừng, PUT mới không lấy được ACK nên trả `503`. PUT lặp của bài đã commit vẫn trả `200` từ DB. Khi badge dừng, router vẫn phát event và group badge có thể bắt kịp nếu quay lại trong retention.

Cụm HA của bài lab chỉ thêm dự phòng cho Kafka. PostgreSQL một instance, Registry một instance và một máy host vẫn là các điểm có thể gây gián đoạn. Không suy ra cam kết uptime từ số lượng broker.

## IV. Reliability

### 38. Acknowledgement · ACK bên gửi và bên đọc

Producer có thể chọn `acks=0` để không chờ phản hồi, `1` để đợi leader ghi cục bộ hoặc `all` để chờ xác nhận theo ISR. LearnTrack chọn all. Với local RF 1, all chỉ tương ứng bản sao duy nhất. Cấu hình này không tự thêm bản sao.

Với [min.insync.replicas](https://kafka.apache.org/44/configuration/topic-configs/) bằng 2 và RF bằng 3, nếu ISR đang có đủ 3 replica thì `acks=all` đợi cả 3. Nếu một replica rời ISR, 2 replica còn lại vẫn có thể xác nhận. Khi ISR chỉ còn 1, broker từ chối ghi. ACK của producer và `ack.acknowledge()` của consumer là hai việc độc lập.

**Vì sao không thử thiếu ISR bằng cách tăng min ISR trên local?** Khi đặt `min.insync.replicas=2` trên topic có RF 1 ở Kafka 4.4.0, PUT vẫn trả `201`. Hàm [effectiveMinIsr trong mã nguồn Kafka 4.4.0](https://github.com/apache/kafka/blob/4.4.0/core/src/main/scala/kafka/cluster/Partition.scala#L221-L228) lấy giá trị nhỏ hơn giữa ngưỡng cấu hình và số replica được gán. Muốn quan sát lỗi thiếu ISR, hãy dùng RF 3 và dừng một broker khi topic yêu cầu đủ 3 ISR như [bài lab 8](LABS.md). Tăng ngưỡng trên local không tạo thêm bản sao.

### 39. Producer Retry · Thử lại thao tác gửi

Kafka producer tự thử lại các lỗi được phân loại retriable, chẳng hạn khi leader vừa đổi. Các [thuộc tính producer](https://kafka.apache.org/44/configuration/producer-configs/) liên quan gồm retries, request timeout, delivery timeout và retry backoff. Dự án giữ mặc định retries dương của client, bật idempotence và giới hạn `delivery.timeout.ms` của enrollment ở 15 giây. Các producer còn lại giữ 120 giây.

`max.block.ms=5000` giới hạn thời gian chờ metadata hoặc buffer khi gửi. `request.timeout.ms=5000` giới hạn chờ một phản hồi. `delivery.timeout.ms=15000` giới hạn thời gian giao record, gồm retry. Mốc đợi future 20 giây bắt đầu sau khi `send` trả về. Nó không bao gồm thời gian chờ khóa, truy vấn Registry hay chờ metadata. Khi gửi lỗi, client nhận `503` và `X-Trace-Id` để tra log. Không có hàng đợi gửi bù trong DB.

### 40. Consumer Retry · Thử lại nghiệp vụ

DB mất kết nối và payload thiếu trường cần thiết cần hai cách xử lý khác nhau. Thử lại khi DB hồi phục có thể giải quyết lỗi. Gửi lại cùng một enrollment ID sai nhiều lần thường vẫn thất bại, nên lỗi validation đã biết có thể chuyển thẳng DLT.

[ProgressRetry](../progress-service/src/main/java/com/khangdev/learntrack/progress/ProgressRetry.java) phân loại `IllegalArgumentException` và lỗi parse thời gian là không retry. Cấu hình hiện tại không đảm bảo mọi lỗi codec đều đi thẳng DLT. Một số ngoại lệ serialization có thể đi hết số lần chờ. Giải mã trong listener giúp giữ raw bytes cho khâu phục hồi.

### 41. Blocking Retry · Thử lại trên đường xử lý hiện tại

Progress dùng `DefaultErrorHandler` với `ExponentialBackOff`. Nếu xử lý v2 lỗi, listener không chủ động ack v2. Container có thể seek lại và giao lại record. Trong thời gian chờ, cùng consumer thread có thể làm chậm cả các partition khác nó phụ trách. Đổi lại record lỗi không phải chuyển ngay sang một luồng khác.

Nếu sau bốn lần xử lý vẫn thất bại, recoverer chuyển event đến DLT. Sau khi việc phục hồi được xác nhận, consumer có thể đi tiếp tới v3. Khi v2 được gửi lại sau đó, `WHERE excluded.applied_version > progress_view.applied_version` giữ v3. Xem [xử lý lỗi Spring Kafka](https://docs.spring.io/spring-kafka/reference/kafka/annotation-error-handling.html).

### 42. Non-blocking Retry · Tách lần thử sau

[BadgeListener](../badge-service/src/main/java/com/khangdev/learntrack/badge/BadgeListener.java) gắn `@RetryableTopic`. Khi cấp huy hiệu thất bại, bản ghi được chuyển sang topic chờ. Consumer chính có thể xử lý event sau. Điều đó đánh đổi thứ tự hoàn tất giữa các record đã tách luồng. Phù hợp với cấp huy hiệu vì thao tác độc lập và có ràng buộc duy nhất.

Non-blocking không có nghĩa mọi thread đều rảnh hay record được xử lý đúng từng mili giây. Consumer của retry topic có thể tạm pause partition cho đến hạn. [BadgeRetry](../badge-service/src/main/java/com/khangdev/learntrack/badge/BadgeRetry.java) cung cấp scheduler để tiếp tục đọc và buộc báo lỗi khi chuyển tiếp thất bại. Xem [các giới hạn của non-blocking retry](https://docs.spring.io/spring-kafka/reference/retrytopic.html).

### 43. Retry Topic · Lịch chờ nằm trong Kafka

Đường đi tối đa là topic chính → `-retry-1000` → `-retry-2000` → `-retry-4000` → `-dlt`. Mỗi chặng có offset riêng. Spring thêm metadata về lần thử và thời điểm đến hạn. CLI bootstrap tạo sẵn topic vì annotation tắt auto-create.

Dữ liệu E1 từng lỗi ở topic chính và retry-1000 rồi thành công tại retry-2000. Khi kiểm tra sự cố, tìm bằng event ID rồi mới nhìn topic và offset. Lag group chính có thể đã bằng 0 ngay cả khi retry còn chờ.

### 44. Dead Letter Topic · Cách ly để xử lý có kiểm soát

Progress và router đọc cùng topic nhưng có DLT riêng. Nếu chỉ progress lỗi, ta có thể gửi lại vào `lab.redrive.view.v1` mà không chạy router lần nữa. Router có `lab.redrive.router.v1`. Badge là group nghiệp vụ duy nhất trên topic completed nên redrive quay về chính topic đó.

`Records.redrive` chỉ cho phép ba DLT đã biết, đọc đúng partition và offset, mặc định in đích. Chỉ `--send` mới gửi. CLI giải mã và kiểm tra payload trước, giữ ID và trace, bỏ header scheduling cũ. Nếu bytes hỏng, lệnh dừng. Cần sửa dữ liệu hoặc codec trước. DLT giữ lịch sử theo retention, redrive không xóa bản cũ. Đừng chạy vòng lặp tự đẩy lại mọi lỗi.

### 45. Backoff · Khoảng chờ có mục đích

Khi DB đang quá tải, retry liên tục sẽ tăng áp lực và khiến nhiều consumer cùng thất bại. Chờ một khoảng giúp phụ thuộc hồi phục. Chi phí là tăng thời gian hoàn tất. Trong bài này, lỗi progress giữ thread trong lúc chờ, còn lỗi badge chuyển sang retry topic.

Phân biệt khoảng chờ giữa hai lần thử với thời gian xử lý một lần thử. Nếu mỗi lần query mất 5 giây và có bốn lần, tổng thời gian có thể là 20 giây cộng 7 giây chờ, chưa kể hạ tầng. Khi chọn timeout cần xét tổng này.

### 46. Exponential Backoff · Tăng thời gian chờ theo cấp số nhân

Với lần thử lại thứ k tính từ 1, công thức là `min(cap, initial × multiplier^(k-1))`. Initial 1 giây và multiplier 2 cho 1, 2, 4 giây. `attempts=4` tính cả lần đầu. Trong blocking retry, `setMaxAttempts(3)` của đối tượng backoff là ba khoảng chờ sau lần đầu.

Đối chiếu các topic `-retry-1000`, `-retry-2000`, `-retry-4000` của badge với giờ ghi log thực tế. Thời gian chờ có thể dài hơn do lịch poll. Đây là retry của consumer, tách biệt với cơ chế retry nội bộ của producer.

### 47. Producer Idempotency · Chống trùng do giao thức gửi lại

Giả sử broker đã ghi batch nhưng phản hồi về producer bị mất. Client gửi lại batch cùng danh tính producer và sequence theo partition. Broker có thể nhận biết bản retry. Bật `enable.idempotence=true`, `acks=all`, retries dương và số request đang bay tối đa 5 mỗi kết nối.

Một lời gọi `send` mới từ ứng dụng là một thao tác mới, kể cả khi payload giống hệt. Idempotence của producer giới hạn bản ghi trùng do chính Kafka client retry. Consumer vẫn cần inbox.

### 48. Consumer Idempotency · Kết quả không đổi khi nhận lặp

Trong `ProgressProjector.apply`, `ProgressRepository.claim` chạy `INSERT INTO consumer_inbox ... ON CONFLICT DO NOTHING`. Nếu trả 0 dòng, bỏ qua duplicate. Nếu thêm được dòng nhưng upsert thất bại, transaction rollback cả inbox để lần thử tiếp theo vẫn xử lý được. Kiểm tra kiểu SELECT trước rồi INSERT sau mà không có unique constraint sẽ có race condition.

Ba lớp bảo vệ khác nhau gồm inbox theo event ID, điều kiện version chống ghi lùi, và khóa nghiệp vụ `(enrollment_id, badge_type)` chống hai sự kiện khác ID cấp cùng thành tích. Xem [ProgressDatabaseTest](../progress-service/src/test/java/com/khangdev/learntrack/progress/ProgressDatabaseTest.java) và [BadgeDatabaseTest](../badge-service/src/test/java/com/khangdev/learntrack/badge/BadgeDatabaseTest.java). Mỗi DB có inbox riêng, nên progress xử lý trước không chặn badge.

### 49. At-most-once · Chấp nhận có thể bỏ sót

`delivery at-most-once` poll một record trên topic thí nghiệm, commit trước rồi dừng mà không xử lý. Khởi tạo consumer mới và đọc committed position. Trong lần đo record có offset 2, commit 3, restart bắt đầu ở 3. Công việc offset 2 đã bị bỏ qua.

Kiểu này có thể phù hợp với dữ liệu lấy mẫu không thiết yếu. Nó không phù hợp với huy hiệu đã hứa cho học viên. Auto commit và at-most-once không phải hai tên của cùng một cơ chế. Thứ tự bền vững giữa xử lý và commit mới quyết định cửa sổ mất việc.

### 50. At-least-once · Chấp nhận có thể lặp

Progress ưu tiên hoàn tất DB rồi mới commit offset. Mất tiến trình giữa hai bước khiến Kafka có thể giao lại event. Inbox biến lần tiếp theo thành no-op hợp lệ, rồi listener ack.

Đảm bảo này cần giả định dữ liệu còn trong retention và có khả năng phục hồi. Một event nằm ở DLT chưa hoàn tất nghiệp vụ. Nếu để nó hết hạn mà không điều tra thì không thể khẳng định nghiệp vụ luôn thành công. Cần theo dõi và quy trình redrive.

### 51. Exactly-once · Xác định phạm vi trước khi kết luận

Router thực hiện read → process → write trong cùng Kafka cluster. Với một offset đầu vào, output đã commit và việc tiến offset của group phải nhất quán. Hàm mapper vẫn có thể chạy hai lần sau rollback. Điều quan trọng là consumer read_committed chỉ thấy lần có hiệu lực.

Trong thí nghiệm, lần một đã ghi output offset 0 rồi abort, lần hai ghi offset 2 rồi commit. Đọc uncommitted thấy hai record, đọc committed thấy một. Nếu ứng dụng phát cùng event ở hai offset nguồn độc lập thì router vẫn có thể tạo hai output đã commit. Đó là lý do dùng event ID xác định và badge unique. Xem [phạm vi EOS của Spring Kafka](https://docs.spring.io/spring-kafka/reference/kafka/exactly-once.html).

### 52. Kafka Transaction · Cách thực hiện trên router

[application.yml của router](../completion-router/src/main/resources/application.yml) đặt `transaction-id-prefix` riêng theo instance. Spring Boot tạo hạ tầng giao dịch Kafka cho listener container. `CompletionListener.route` kiểm tra `kafka.inTransaction()` rồi gửi bằng template cùng factory. `send(...).join()` chỉ chờ send, container còn phải đưa offset vào transaction và commit sau khi method trả thành công.

Nếu method ném lỗi, container abort. [RouterRecovery](../completion-router/src/main/java/com/khangdev/learntrack/router/RouterRecovery.java) dùng `DefaultAfterRollbackProcessor` thử lại, sau đó recover bằng giao dịch Kafka mới ghi DLT và offset đã recover. `LAB_ABORT_ONCE=true` tạo lỗi sau send đầu tiên đủ điều kiện, mỗi lần khởi động process lại có thể gây lỗi một lần.

Không ghép `@RetryableTopic` vào container transaction này. Badge chạy process riêng với read_committed và transaction PostgreSQL cho inbox + badge. Không có transaction phân tán giữa PostgreSQL và Kafka. Xem [giao dịch trong Spring Kafka](https://docs.spring.io/spring-kafka/reference/kafka/transactions.html).

## V. Message Management

### 53. Serialization · Biến dữ liệu thành bytes

`CompletionService` tạo Java object từ [LessonCompleted.avsc](../contracts/src/main/avro/LessonCompleted.avsc). `EventCodec.encode` gọi Confluent serializer để tra schema và tạo wire payload có schema ID.

Tầng Kafka dùng `ByteArraySerializer` vì codec đã tạo bytes. Nếu đem mảng đó qua serializer Avro lần nữa, consumer sẽ nhận định dạng khác mong đợi. Key dùng StringSerializer riêng. Khi đo dung lượng mạng, phải tính cả framing, key và headers.

### 54. Deserialization · Khôi phục dữ liệu đúng schema

Consumer dùng `ByteArrayDeserializer` để nhận bytes gốc. Adapter gọi `codec.lesson` hoặc `codec.course` theo loại topic. Registry cung cấp writer schema theo ID, client cache schema và dựng object cụ thể theo cấu hình. `specific.avro.reader=true` tạo class Avro đã sinh, Protobuf dùng `specific.protobuf.value.type`.

Giải mã thành công chỉ có nghĩa cấu trúc đọc được. Validate tiếp UUID, key, version dương, thời gian và phạm vi số bài. Nếu producer gửi count 5/3, serializer có thể vẫn mã hóa được hai số int, nhưng ứng dụng phải từ chối. Khi giải mã lỗi bên trong listener, recoverer vẫn cầm record bytes để ghi DLT.

### 55. Schema Registry · Quản lý hợp đồng có phiên bản

Subject là tên chuỗi phiên bản hợp đồng. `TopicNameStrategy` tạo `learning.progress.v1-value` và `learning.completed.v1-value`. Schema ID trong wire payload cho phép tra schema đã đăng ký. Version trong subject là thứ tự thay đổi của subject đó. Hai subject có thể dùng cùng một schema ID. Không lấy schema ID làm số lần cập nhật tiến độ.

`Lab.bootstrap` dùng codec bật đăng ký, đặt chính sách trước, serialize và deserialize mẫu thật để kiểm tra. Codec runtime tắt tự đăng ký. Nếu deploy producer mới trước khi đăng ký schema, serializer có thể lỗi trước `send` và PUT sẽ rollback. Kiểm tra `GET http://localhost:18081/subjects`, `/subjects/learning.progress.v1-value/versions/latest` và `/config/learning.progress.v1-value`.

### 56. Schema Evolution · Tiến hóa hợp đồng

Phân biệt ba con số. `version=3` trong event là lần cập nhật thứ ba của E1. Schema V2 mô tả cấu trúc dữ liệu mới. Hậu tố `.v1` của topic là thế hệ hợp đồng do ứng dụng quy ước. Thêm field tương thích có thể tăng schema version mà vẫn giữ topic cũ.

Quy trình an toàn gồm kiểm tra compatibility, chạy fixture cũ và mới qua reader thực tế, đăng ký schema rồi triển khai theo thứ tự thích hợp. Khi đổi schema, nhớ kiểm thử record cũ còn trong topic chính, retry topic và DLT.

### 57. Backward Compatibility · Reader mới đọc dữ liệu cũ

Writer V1 chưa có `clientSource`. Reader V2 thêm field kiểu union null/string với default null. Khi đọc bản ghi cũ, Avro dùng default trong reader schema cho field thiếu. Điều này cho phép nâng consumer trước rồi mới nâng producer khi chỉ bảo đảm backward.

[SchemaEvolutionTest](../contracts/src/test/java/com/khangdev/events/SchemaEvolutionTest.java) tạo schema V2 trong bộ nhớ, encode V1 và thực sự đọc bằng V2. Test kiểm tra `clientSource == null`. Thêm field bắt buộc nhưng không có default có thể khiến quá trình replay dữ liệu cũ thất bại.

### 58. Forward Compatibility · Reader cũ đọc dữ liệu mới

Bây giờ writer V2 gửi `clientSource=mobile`. Reader V1 không biết field này, Avro bỏ qua nó và giữ lại `eventId`, `completedCount`. Bài test đọc ngược V2 về V1 và so sánh các giá trị. Chỉ có forward thì có thể nâng producer trước, nhưng cần xem xét các record cũ khi chuẩn bị nâng consumer.

Đổi ý nghĩa field vẫn có thể làm hỏng nghiệp vụ dù wire format hợp lệ. Ví dụ chuyển `completedCount` từ số bài sang phần trăm nhưng vẫn dùng int có thể qua kiểm tra cấu trúc. Cần cả kiểm tra nghiệp vụ.

### 59. Full Compatibility · Hai chiều và nhiều thế hệ

FULL yêu cầu backward và forward với phiên bản liền trước. FULL_TRANSITIVE xét tất cả phiên bản đã đăng ký của subject. Progress dùng FULL_TRANSITIVE vì muốn cả consumer cũ và replay dữ liệu cũ vẫn chạy được khi deploy độc lập.

[check-schema.ps1](../scripts/check-schema.ps1) gọi API kiểm tra ứng viên với latest, không đăng ký schema thử. Thêm field tùy chọn phải trả true. Đổi `completedCount` từ int sang string phải trả false. Bước đăng ký do Registry kiểm tra theo policy của subject. Xem [bảng tương thích theo định dạng](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html).

### 60. Avro · Hợp đồng của tiến độ

Avro mô tả record bằng schema có namespace, tên field và kiểu. Maven chạy `avro-maven-plugin` sinh `LessonCompleted` trong target. Dữ liệu nhị phân được ghi theo writer schema, vì vậy có thể gọn hơn việc gửi cả tên trường trong từng JSON object. Muốn đọc đúng cần writer schema tương ứng.

Xem `contracts/pom.xml` và thử đặt breakpoint tại `EventCodec.encode(LessonCompleted)`. Không chỉnh file sinh trong target. Khi đổi schema, sửa file .avsc, sinh lại lớp rồi chạy compatibility test. Trong ứng dụng, version là long, hai số đếm là int, UUID và thời gian UTC là chuỗi được validate riêng.

### 61. Protobuf · Hợp đồng của sự kiện hoàn thành

[course_completed.proto](../contracts/src/main/proto/course_completed.proto) gán số 1 cho event_id, 2 cho source_event_id, 3 cho enrollment_id và 6 cho version. Field number là định danh trên wire. Không tái dùng số của một field đã xóa cho ý nghĩa mới. Nên khai báo `reserved` với số và tên đã bỏ.

`CompletionMapper` dùng builder `CourseEvents.CourseCompleted`. Test schema tạo descriptor V2 bổ sung field số 7, đọc message cũ và cho reader cũ đọc message mới. Unknown field được bảo toàn trong thí nghiệm binary. Subject completed dùng BACKWARD_TRANSITIVE. Điều này không cam kết mọi kiểu thay đổi Protobuf tương thích forward.

### 62. Retention Policy · Giữ lịch sử trong bao lâu

Các topic nghiệp vụ dùng `cleanup.policy=delete` theo mặc định và retention bảy ngày, retry một ngày, DLT 14 ngày. Retention áp dụng độc lập với trạng thái xử lý của consumer. Consumer dừng quá lâu có thể mất đoạn log cần đọc. Với `earliest`, nó tiếp tục ở điểm sớm nhất còn giữ nếu offset cũ đã ngoài phạm vi, nên cần giám sát cả thời gian ngừng.

Topic `lab.retention.v1` dùng 120 giây và segment nhỏ. Sau khi chạy `logs`, ban đầu thấy 240 record, sau chu kỳ dọn thấy 0 record với start/end đều bằng 80 trên mỗi partition. Offset không quay về 0 khi dữ liệu bị xóa. Mốc 120 giây không phải cam kết xóa chính xác từng record ở giây đó.

### 63. Log Compaction · Giữ trạng thái theo key

Topic `lab.progress.latest.v1` có `cleanup.policy=compact`. Producer ghi E1:v1, E2:v1, E1:v2, E1:v3 rồi E2:null. Cleaner có thể bỏ các phiên bản cũ của E1 và giữ phiên bản mới nhất. E2:null là tombstone, biểu thị xóa trạng thái của E2. Chuỗi chữ `"null"` vẫn là giá trị bình thường.

Lần đo sau dọn chỉ thấy E1 ở offset 3 và tombstone E2 ở offset 4 trong nhóm key ví dụ. Offset cũ không được đánh số lại. Tombstone cũng có thể bị dọn về sau. Reader khôi phục phải xử lý null đúng lúc và không dựa vào giả định log lúc nào cũng chỉ có một record mỗi key. Compaction không thay thế unique constraint.

### 64. Log Segment · Đơn vị tổ chức và dọn dữ liệu

Một partition chia thành các file segment có base offset và chỉ mục. Producer ghi vào active segment. Khi đủ điều kiện về kích thước hoặc thời gian, broker roll sang segment khác. Các segment đóng là đối tượng để xóa theo retention hoặc viết lại khi compact. Một record cũ trong segment còn mới có thể tồn tại lâu hơn thời gian mong đợi.

Bài thử đặt `segment.bytes=1048576` và `segment.ms=30000`. `Records.logs` gửi thêm 80 payload 32 KiB mỗi partition để tạo nhiều segment. Điều này giúp quan sát cleanup trong vài phút. Các thông số nhỏ chỉ phù hợp cho lab.

### 65. Message Ordering · Từ request đến kết quả cuối

Thứ tự offset chỉ được đảm bảo trong cùng một partition. Để biến nó thành thứ tự nghiệp vụ, cần bảo vệ trước và sau Kafka. Trước Kafka, khóa ghi `PESSIMISTIC_WRITE` tuần tự hóa thay đổi cùng enrollment. Hai PUT thành công cùng enrollment gửi tuần tự vì giữ khóa đến khi nhận ACK và commit DB. Tại Kafka, key cố định đưa các event vào cùng partition nếu số partition và cách serialize key không đổi.

Sau Kafka, xử lý song song, retry topic và redrive có thể làm thứ tự hoàn thành khác thứ tự ban đầu. Version guard ở progress ngăn trạng thái lùi. Badge dùng khóa duy nhất vì thao tác cấp một lần không cần thực hiện theo thứ tự bài học. Hai group khác nhau có thể quan sát cùng event ở hai thời điểm khác nhau.

## Tự kiểm tra sau khi chạy

- Nếu PUT trả 201 nhưng GET vẫn là 0/3, đối chiếu trace ID với log ACK rồi xem lag của group progress, DLT và bảng `progress_view`.
- Nếu cùng một event xuất hiện ở hai offset, kiểm tra event ID, các lần send và redrive, transaction isolation và topic retry trước khi kết luận hệ thống cấp trùng.
- Nếu lag bằng 0 nhưng chưa có badge, xác nhận có snapshot đủ số bài, router commit transaction, group badge đã đọc, các retry topic không còn chờ và DLT không có lỗi.
- Nếu consumer mới không đọc được dữ liệu cũ, kiểm tra group offset, retention, subject và khả năng đọc writer schema cũ. Đây là bốn nguyên nhân độc lập.
