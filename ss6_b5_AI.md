# BÀI 5: Thực hành Thiết kế Hệ thống Hướng Sự kiện và Xử lý Đơn hàng

## Creative / Advanced

## 1. Mô tả ngắn gọn ý đồ thiết kế quy trình 3 bước

Trong bài toán SpeedyCart, sau khi đơn hàng hoàn tất, hệ thống cần thực hiện nhiều hành động phụ như gửi email xác nhận, cộng điểm tích lũy và thông báo cho kho đóng gói. Nếu các hành động này được xử lý trực tiếp trong API đặt hàng, người dùng sẽ phải chờ lâu hơn và hệ thống dễ bị ảnh hưởng dây chuyền khi một dịch vụ phụ gặp lỗi.

Vì vậy, tôi thiết kế quy trình tương tác với AI theo 3 bước:

1. **Bước 1 - Options & Trade-offs:**
   Yêu cầu AI tư vấn lựa chọn Message Broker phù hợp giữa Apache Kafka và RabbitMQ. Mục tiêu là hiểu điểm mạnh, điểm yếu, hiệu năng, khả năng mở rộng và độ tin cậy của từng giải pháp.

2. **Bước 2 - What-if Scenario:**
   Yêu cầu AI phân tích kịch bản Email Service bị sập trong 3 tiếng. Mục tiêu là kiểm tra khả năng chống mất message, khả năng xử lý lại khi service hoạt động trở lại và cơ chế chống gửi trùng email bằng Redis Idempotency Key.

3. **Bước 3 - Code Generation with CoT:**
   Yêu cầu AI đóng vai Senior Developer, phân tích từng bước logic xử lý rồi sinh mã nguồn Java Spring Boot cho Kafka Consumer. Consumer cần dùng `@KafkaListener`, RedisTemplate để chống trùng event, retry khi lỗi Mail Server và chuyển message sang DLQ sau 3 lần thất bại.

Cách chia 3 bước này giúp quá trình làm việc với AI có tính tăng dần: đầu tiên chọn kiến trúc, sau đó kiểm tra tình huống lỗi, cuối cùng mới sinh code triển khai thực tế.

---

# 2. Nội dung 3 Prompt tương ứng với 3 bước

## 2.1. Prompt Bước 1 - Tư vấn và lựa chọn Broker

**Prompt gửi cho AI:**

Bạn hãy đóng vai trò là một **System Designer** có kinh nghiệm thiết kế kiến trúc hướng sự kiện cho hệ thống thương mại điện tử.

### Bối cảnh

SpeedyCart là hệ thống thương mại điện tử. Sau khi đơn hàng hoàn tất, hệ thống cần phát ra sự kiện `OrderCompletedEvent` để các service khác xử lý độc lập:

- Email Service: gửi email xác nhận đơn hàng.
- Loyalty Service: cộng điểm tích lũy cho khách hàng.
- Warehouse Service: thông báo kho đóng gói hàng.

Mục tiêu là API đặt hàng phản hồi nhanh, các service phụ không làm chậm luồng chính và có thể scale độc lập.

### Nhiệm vụ

Hãy tư vấn và so sánh 2 giải pháp Message Broker:

1. Apache Kafka.
2. RabbitMQ.

### Yêu cầu phân tích

Hãy lập bảng so sánh dựa trên các tiêu chí:

- Mô hình hoạt động.
- Hiệu năng.
- Khả năng mở rộng.
- Độ tin cậy.
- Cách message được lưu trữ.
- Cách consumer nhận message.
- Khả năng replay event.
- Độ phức tạp triển khai.
- Trường hợp nên dùng.

Sau bảng so sánh, hãy đưa ra khuyến nghị broker phù hợp cho SpeedyCart khi hệ thống cần xử lý nhiều sự kiện đơn hàng và có thể mở rộng trong tương lai.

### Định dạng đầu ra

Trả lời theo cấu trúc:

1. Tóm tắt bài toán.
2. Bảng so sánh Kafka và RabbitMQ.
3. Phân tích trade-off.
4. Khuyến nghị lựa chọn cho SpeedyCart.
5. Kết luận ngắn gọn.

---

## 2.2. Prompt Bước 2 - What-if Scenario: Email Service bị sập 3 tiếng

**Prompt gửi cho AI:**

Tiếp tục đóng vai trò là **System Designer** cho SpeedyCart. Ở bước trước, hệ thống đã lựa chọn kiến trúc hướng sự kiện dùng Message Broker để phát sự kiện `OrderCompletedEvent`.

### Kịch bản giả định

Nếu **Email Service bị sập nguồn trong 3 tiếng**, trong thời gian đó hệ thống vẫn tiếp tục có đơn hàng mới và Order Service vẫn publish event `OrderCompletedEvent` lên broker.

### Câu hỏi cần phân tích

1. Tin nhắn trên Broker có bị mất không?
2. Khi Email Service hoạt động trở lại, làm thế nào để nó tiếp tục xử lý các event chưa gửi email?
3. Làm thế nào để đảm bảo mỗi đơn hàng chỉ gửi đúng 1 email xác nhận?
4. Nếu message bị gửi lại hoặc consumer xử lý lại cùng một event, làm sao chống gửi trùng email?
5. Hãy đề xuất giải pháp dùng Redis làm **Idempotency Key Store**.

### Yêu cầu thiết kế

Hãy trình bày:

- Cơ chế lưu message của broker.
- Cơ chế consumer group hoặc queue giúp service tiếp tục đọc message sau khi khởi động lại.
- Thiết kế idempotency key theo `eventId` hoặc `orderId`.
- Cách dùng Redis key, ví dụ:
  - `email:sent:{eventId}`
  - `email:lock:{eventId}`

- TTL gợi ý cho Redis key.
- Luồng xử lý chi tiết:
  1. Nhận event.
  2. Kiểm tra event đã gửi email chưa.
  3. Nếu chưa, đặt lock xử lý.
  4. Gửi email.
  5. Đánh dấu event đã xử lý.
  6. Nếu lỗi, cho phép retry.

- Phân tích các edge case:
  - Consumer crash giữa lúc đang gửi email.
  - Mail server lỗi tạm thời.
  - Broker gửi lại message.
  - Redis bị mất kết nối.

### Định dạng đầu ra

Trả lời theo cấu trúc:

1. Phân tích kịch bản service bị sập.
2. Message có bị mất không?
3. Giải pháp idempotency với Redis.
4. Luồng xử lý chống gửi trùng email.
5. Edge cases và cách xử lý.
6. Kết luận.

---

## 2.3. Prompt Bước 3 - Sinh mã nguồn CoT cho Kafka Consumer

**Prompt gửi cho AI:**

Bạn hãy đóng vai trò là một **Senior Java Spring Boot Developer**.

Tôi cần bạn sinh mã nguồn Java Spring Boot cho một Kafka Consumer xử lý sự kiện `OrderCompletedEvent` trong hệ thống SpeedyCart.

### Bối cảnh

Khi Order Service hoàn tất đơn hàng, nó publish event `OrderCompletedEvent` lên Kafka topic:

```text
order.completed
```

Email Service sẽ consume event này để gửi email xác nhận cho khách hàng. Tuy nhiên, hệ thống cần chống gửi trùng email nếu Kafka gửi lại message hoặc consumer xử lý lại cùng một event.

### Yêu cầu suy luận

Hãy áp dụng cấu trúc **step-by-step reasoning**. Không cần trình bày suy nghĩ ẩn, chỉ cần trình bày các bước logic có thể kiểm chứng:

1. Nhận event từ Kafka.
2. Kiểm tra Redis xem event đã gửi email chưa.
3. Nếu đã gửi, bỏ qua.
4. Nếu chưa gửi, đặt processing lock bằng Redis.
5. Gọi Email Service để gửi email.
6. Nếu gửi thành công, đánh dấu event đã xử lý trong Redis.
7. Nếu gửi thất bại do Mail Server, ném exception để Kafka retry.
8. Sau 3 lần thất bại, chuyển message sang Dead Letter Queue / Dead Letter Topic.
9. Ghi log đầy đủ bằng `@Slf4j`.

### Ràng buộc kỹ thuật

Code phải sử dụng:

- Java Spring Boot.
- Spring Kafka.
- `@KafkaListener`.
- `@RetryableTopic` hoặc cấu hình retry tương đương.
- `@DltHandler` hoặc Dead Letter Topic tương đương.
- RedisTemplate để kiểm tra idempotency.
- Lombok `@RequiredArgsConstructor`.
- Lombok `@Slf4j`.

### Redis key yêu cầu

Dùng các key sau:

```text
email:sent:{eventId}
email:lock:{eventId}
```

Trong đó:

- `email:sent:{eventId}` dùng để đánh dấu email đã gửi thành công.
- `email:lock:{eventId}` dùng để tránh nhiều consumer xử lý cùng một event tại cùng thời điểm.

### Yêu cầu code

Hãy sinh mã nguồn hoàn chỉnh gồm:

1. `OrderEventListener`
2. `OrderCompletedEvent`
3. `EmailService`
4. `MailServerException`
5. `DuplicateEventProcessingException`
6. `application.yml` cấu hình Kafka topic, retry, Redis TTL nếu cần

### Điều kiện xử lý

- Nếu event đã tồn tại key `email:sent:{eventId}` thì log và bỏ qua.
- Nếu không lấy được lock `email:lock:{eventId}` thì log và bỏ qua hoặc ném exception phù hợp.
- Nếu gửi email thành công thì set key `email:sent:{eventId}` với TTL 30 ngày.
- Luôn xóa processing lock sau khi xử lý xong hoặc gặp lỗi.
- Nếu lỗi Mail Server thì retry tối đa 3 lần.
- Sau 3 lần thất bại thì chuyển sang DLT.
- Log:
  - INFO khi nhận event.
  - INFO khi bỏ qua event đã xử lý.
  - INFO khi gửi email thành công.
  - WARN khi không lấy được lock hoặc chuẩn bị retry.
  - ERROR khi lỗi gửi email hoặc message vào DLT.

### Định dạng đầu ra

Trả lời theo cấu trúc:

1. Phân tích từng bước logic xử lý.
2. Code Java hoàn chỉnh.
3. Giải thích cách hoạt động của retry và DLT.
4. Giải thích cách Redis chống gửi trùng email.
5. Kết luận.

---

# 3. Minh chứng thực tế: Log chat của cả 3 lượt

## 3.1. Log chat Bước 1 - So sánh Broker Kafka và RabbitMQ

### Phản hồi AI:

## 1. Tóm tắt bài toán

SpeedyCart cần xử lý các hành động phụ sau khi đơn hàng hoàn tất như gửi email xác nhận, cộng điểm thành viên và thông báo cho kho. Đây là các tác vụ không nên xử lý trực tiếp trong API đặt hàng vì sẽ làm tăng thời gian phản hồi cho người dùng.

Giải pháp phù hợp là kiến trúc hướng sự kiện. Order Service chỉ cần phát ra `OrderCompletedEvent`. Các service khác sẽ consume event này và xử lý độc lập.

Hai lựa chọn broker phổ biến là Apache Kafka và RabbitMQ.

---

## 2. Bảng so sánh Kafka và RabbitMQ

| Tiêu chí               | Apache Kafka                                                         | RabbitMQ                                                                        |
| ---------------------- | -------------------------------------------------------------------- | ------------------------------------------------------------------------------- |
| Mô hình hoạt động      | Distributed event streaming platform                                 | Message broker truyền thống theo mô hình queue/exchange                         |
| Cách lưu message       | Message được append vào log theo topic partition                     | Message được lưu trong queue cho đến khi consumer xử lý và ack                  |
| Hiệu năng              | Rất cao, phù hợp throughput lớn                                      | Cao, nhưng thường phù hợp message routing và queue workload hơn                 |
| Khả năng mở rộng       | Rất tốt nhờ partition và consumer group                              | Tốt, nhưng scale phức tạp hơn với workload cực lớn                              |
| Độ tin cậy             | Cao nếu cấu hình replication, retention, ack phù hợp                 | Cao nếu dùng durable queue, persistent message, consumer ack, publisher confirm |
| Consumer nhận message  | Consumer chủ động pull message từ topic                              | Broker push message đến consumer                                                |
| Replay event           | Rất mạnh, có thể đọc lại event cũ trong thời gian retention          | Không phải thế mạnh chính, message thường bị xóa sau khi ack                    |
| Routing phức tạp       | Không mạnh bằng RabbitMQ                                             | Rất mạnh nhờ exchange, routing key, binding                                     |
| Độ phức tạp triển khai | Cao hơn, cần hiểu partition, offset, consumer group                  | Dễ tiếp cận hơn cho queue-based messaging                                       |
| Phù hợp với            | Event streaming, audit log, analytics, high throughput, replay event | Task queue, workflow routing, request/reply, message routing linh hoạt          |

---

## 3. Phân tích trade-off

### Kafka

Kafka phù hợp với hệ thống có lượng sự kiện lớn, cần mở rộng mạnh và có nhu cầu replay event. Với SpeedyCart, nếu sau này muốn thêm các service khác như Analytics Service, Recommendation Service hoặc Fraud Detection Service, Kafka rất phù hợp vì event vẫn được lưu trong topic theo thời gian retention.

Ưu điểm:

- Throughput cao.
- Scale tốt bằng partition.
- Consumer group giúp nhiều instance cùng xử lý song song.
- Có thể replay event.
- Phù hợp event-driven architecture dài hạn.

Nhược điểm:

- Triển khai và vận hành phức tạp hơn RabbitMQ.
- Cần thiết kế partition key hợp lý.
- Cần quản lý offset, consumer lag, retention.

### RabbitMQ

RabbitMQ phù hợp nếu hệ thống cần message queue truyền thống, routing linh hoạt và dễ triển khai. Ví dụ, nếu SpeedyCart chỉ cần gửi email, xử lý kho và cộng điểm một cách đơn giản, RabbitMQ có thể đáp ứng tốt.

Ưu điểm:

- Dễ học hơn Kafka.
- Routing mạnh nhờ exchange và routing key.
- Phù hợp task queue.
- Có acknowledgment để đảm bảo message được xử lý.

Nhược điểm:

- Replay event không phải thế mạnh.
- Khi cần xử lý event streaming lớn, Kafka thường phù hợp hơn.
- Scale theo chiều ngang cho throughput rất lớn có thể phức tạp hơn Kafka.

---

## 4. Khuyến nghị lựa chọn cho SpeedyCart

Với SpeedyCart, nếu mục tiêu chỉ là xử lý vài tác vụ nền như gửi email, cộng điểm và báo kho, RabbitMQ là lựa chọn đơn giản và dễ triển khai.

Tuy nhiên, nếu hệ thống định hướng mở rộng lâu dài, có nhiều sự kiện đơn hàng, cần audit log, replay event, analytics và nhiều consumer group độc lập, Kafka là lựa chọn tốt hơn.

Khuyến nghị cuối cùng:

```text
Chọn Apache Kafka cho SpeedyCart.
```

Lý do:

- Đơn hàng là dữ liệu quan trọng.
- Có thể có nhiều consumer độc lập cùng đọc `OrderCompletedEvent`.
- Có thể replay event nếu cần xử lý lại.
- Scale tốt khi số lượng đơn hàng tăng.
- Phù hợp với kiến trúc event-driven dài hạn.

---

## 5. Kết luận

Cả Kafka và RabbitMQ đều có thể dùng cho SpeedyCart. RabbitMQ phù hợp với hệ thống nhỏ và routing đơn giản. Kafka phù hợp hơn với hệ thống thương mại điện tử cần mở rộng, nhiều consumer độc lập và khả năng replay event. Vì vậy, trong bài toán này, Kafka là lựa chọn phù hợp hơn.

---

## 3.2. Log chat Bước 2 - Thiết kế chống trùng lặp với Redis

### Phản hồi AI:

## 1. Phân tích kịch bản Email Service bị sập

Nếu Email Service bị sập trong 3 tiếng, Order Service vẫn tiếp tục hoạt động và publish `OrderCompletedEvent` lên Kafka topic `order.completed`.

Trong thời gian Email Service bị sập:

- Không có consumer nào trong Email Service xử lý event.
- Kafka vẫn lưu event trong topic theo cấu hình retention.
- Offset của consumer group Email Service chưa được commit cho các message chưa xử lý.
- Khi Email Service khởi động lại, nó có thể tiếp tục đọc từ offset gần nhất chưa xử lý.

Vì vậy, nếu Kafka được cấu hình retention đủ dài và broker hoạt động bình thường, message không bị mất chỉ vì Email Service ngừng hoạt động 3 tiếng.

---

## 2. Message có bị mất không?

Message thường không bị mất nếu đáp ứng các điều kiện:

1. Kafka topic có retention đủ dài, ví dụ 7 ngày.
2. Producer publish thành công và nhận ack từ Kafka.
3. Kafka cluster có replication phù hợp.
4. Consumer chỉ commit offset sau khi xử lý thành công.
5. Email Service không dùng logic auto-commit sai cách khiến offset bị commit trước khi gửi email.

Với RabbitMQ, message cũng có thể không mất nếu:

- Queue là durable.
- Message là persistent.
- Consumer dùng manual acknowledgement.
- Broker không xóa message cho đến khi consumer xử lý xong và ack.

---

## 3. Giải pháp idempotency với Redis

Ngay cả khi broker đảm bảo không mất message, hệ thống vẫn có thể gặp tình huống message bị xử lý lại. Ví dụ:

- Consumer gửi email thành công nhưng crash trước khi commit offset.
- Kafka rebalance khiến message được giao lại.
- Retry topic gửi lại event.
- Người vận hành replay event.

Vì vậy, Email Service cần idempotency để đảm bảo mỗi event chỉ tạo ra một email xác nhận.

Thiết kế Redis key:

```text
email:sent:{eventId}
```

Dùng để đánh dấu event đã gửi email thành công.

```text
email:lock:{eventId}
```

Dùng để tránh nhiều consumer xử lý cùng event tại cùng thời điểm.

TTL gợi ý:

- `email:sent:{eventId}`: 30 ngày hoặc lâu hơn tùy chính sách lưu đơn hàng.
- `email:lock:{eventId}`: 5 phút đến 15 phút để tránh lock treo nếu consumer crash.

---

## 4. Luồng xử lý chống gửi trùng email

### Bước 1: Nhận event

Email Service nhận `OrderCompletedEvent` từ Kafka.

Event có các trường quan trọng:

- `eventId`
- `orderId`
- `customerId`
- `customerEmail`
- `totalAmount`
- `completedAt`

---

### Bước 2: Kiểm tra event đã gửi email chưa

Kiểm tra Redis:

```text
GET email:sent:{eventId}
```

Nếu key tồn tại, nghĩa là email xác nhận đã được gửi trước đó. Consumer ghi log và bỏ qua event.

---

### Bước 3: Đặt processing lock

Trước khi gửi email, consumer đặt lock:

```text
SET email:lock:{eventId} PROCESSING NX EX 300
```

Ý nghĩa:

- `NX`: chỉ set nếu key chưa tồn tại.
- `EX 300`: lock hết hạn sau 300 giây.

Nếu không lấy được lock, nghĩa là có consumer khác đang xử lý event này. Consumer hiện tại nên bỏ qua hoặc retry sau.

---

### Bước 4: Gửi email

Nếu lấy lock thành công, Email Service gọi Mail Server để gửi email xác nhận.

---

### Bước 5: Đánh dấu đã xử lý

Nếu gửi email thành công, set key:

```text
SET email:sent:{eventId} SENT EX 2592000
```

Trong đó `2592000` giây tương đương khoảng 30 ngày.

---

### Bước 6: Xóa lock

Sau khi xử lý xong, xóa:

```text
DEL email:lock:{eventId}
```

---

## 5. Edge cases và cách xử lý

### Edge case 1: Broker gửi lại message

Nếu Kafka gửi lại cùng event, consumer kiểm tra `email:sent:{eventId}`. Nếu key đã tồn tại thì bỏ qua, không gửi email lần nữa.

---

### Edge case 2: Email Service crash trước khi gửi email

Nếu consumer crash sau khi đặt lock nhưng trước khi gửi email, key `email:lock:{eventId}` sẽ tự hết hạn sau TTL. Sau đó message có thể được xử lý lại.

---

### Edge case 3: Email Service crash sau khi gửi email nhưng trước khi set `email:sent`

Đây là tình huống khó nhất. Email thực tế đã được gửi, nhưng Redis chưa ghi nhận trạng thái đã gửi. Khi message được xử lý lại, hệ thống có thể gửi email lần nữa.

Cách giảm rủi ro:

- Sử dụng idempotency key ở Mail Provider nếu có.
- Lưu trạng thái gửi email vào database cùng transaction nghiệp vụ.
- Dùng Outbox Pattern.
- Gửi email có `messageId` cố định theo `eventId`.
- Ưu tiên Email Provider hỗ trợ chống trùng message.

---

### Edge case 4: Mail Server lỗi tạm thời

Nếu Mail Server timeout hoặc lỗi 5xx, consumer ném `MailServerException`. Kafka retry lại tối đa 3 lần. Nếu vẫn thất bại, message được chuyển sang Dead Letter Topic để xử lý thủ công hoặc retry sau.

---

### Edge case 5: Redis bị mất kết nối

Nếu Redis lỗi, hệ thống không thể kiểm tra idempotency. Có 2 hướng:

- Fail-closed: không gửi email, ném exception để retry sau.
- Fail-open: vẫn gửi email, chấp nhận rủi ro trùng.

Trong bài toán tránh làm phiền khách hàng, nên chọn fail-closed. Tức là nếu Redis không khả dụng, không gửi email ngay mà retry sau.

---

## 6. Kết luận

Nếu Email Service sập trong 3 tiếng, message không nhất thiết bị mất nếu broker được cấu hình đúng. Khi Email Service hoạt động lại, nó có thể tiếp tục consume các event chưa xử lý.

Tuy nhiên, broker chỉ giúp đảm bảo message được giao lại, không tự đảm bảo hành động gửi email chỉ xảy ra đúng một lần. Vì vậy, cần thiết kế idempotency ở phía Email Service. Redis có thể được dùng làm Idempotency Key Store với key `email:sent:{eventId}` và `email:lock:{eventId}` để giảm nguy cơ gửi email trùng.

---

## 3.3. Log chat Bước 3 - Mã nguồn Java Kafka Consumer tích hợp Redis, Retry và DLQ

### Phản hồi AI:

## 1. Phân tích từng bước logic xử lý

Kafka Consumer `OrderEventListener` sẽ xử lý event theo thứ tự sau:

1. Nhận `OrderCompletedEvent` từ topic `order.completed`.
2. Validate event để đảm bảo `eventId`, `orderId`, `customerEmail` không rỗng.
3. Tạo Redis key:
   - `email:sent:{eventId}`
   - `email:lock:{eventId}`

4. Kiểm tra `email:sent:{eventId}`:
   - Nếu tồn tại, nghĩa là email đã gửi, consumer bỏ qua event.

5. Nếu chưa gửi, đặt lock bằng Redis:
   - `SET email:lock:{eventId} PROCESSING NX EX 300`

6. Nếu không lấy được lock:
   - Có consumer khác đang xử lý event.
   - Ghi log WARN và bỏ qua.

7. Nếu lấy lock thành công:
   - Gọi `EmailService.sendOrderConfirmationEmail(event)`.

8. Nếu gửi email thành công:
   - Set `email:sent:{eventId}` với TTL 30 ngày.
   - Xóa lock.

9. Nếu lỗi Mail Server:
   - Xóa lock.
   - Ném `MailServerException` để Spring Kafka retry.

10. Nếu retry 3 lần vẫn thất bại:

- Message được chuyển sang Dead Letter Topic.
- `@DltHandler` ghi log ERROR để đội vận hành kiểm tra.

Lưu ý: Cơ chế này giúp giảm nguy cơ gửi email trùng. Để đảm bảo tuyệt đối trong production, nên kết hợp thêm idempotency key ở email provider hoặc lưu trạng thái gửi email vào database/outbox.

---

# 2. Code Java hoàn chỉnh

## 2.1. application.yml

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
    consumer:
      group-id: email-service
      auto-offset-reset: earliest
      enable-auto-commit: false
      properties:
        spring.json.trusted.packages: "com.speedycart.events"
    listener:
      ack-mode: record
    producer:
      properties:
        spring.json.add.type.headers: false

  data:
    redis:
      host: localhost
      port: 6379
      timeout: 3000ms

speedycart:
  kafka:
    topics:
      order-completed: order.completed
  email:
    idempotency:
      sent-ttl-days: 30
      lock-ttl-minutes: 5
```

---

## 2.2. OrderCompletedEvent.java

```java
package com.speedycart.events;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;

@Getter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderCompletedEvent {

    private String eventId;
    private Long orderId;
    private String customerId;
    private String customerEmail;
    private String customerName;
    private BigDecimal totalAmount;
    private Instant completedAt;
}
```

---

## 2.3. EmailService.java

```java
package com.speedycart.email;

import com.speedycart.events.OrderCompletedEvent;

public interface EmailService {

    void sendOrderConfirmationEmail(OrderCompletedEvent event);
}
```

---

## 2.4. MailServerException.java

```java
package com.speedycart.email;

public class MailServerException extends RuntimeException {

    public MailServerException(String message) {
        super(message);
    }

    public MailServerException(String message, Throwable cause) {
        super(message, cause);
    }
}
```

---

## 2.5. DuplicateEventProcessingException.java

```java
package com.speedycart.email;

public class DuplicateEventProcessingException extends RuntimeException {

    public DuplicateEventProcessingException(String message) {
        super(message);
    }
}
```

---

## 2.6. InvalidOrderEventException.java

```java
package com.speedycart.email;

public class InvalidOrderEventException extends RuntimeException {

    public InvalidOrderEventException(String message) {
        super(message);
    }
}
```

---

## 2.7. OrderEventListener.java

```java
package com.speedycart.email;

import com.speedycart.events.OrderCompletedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.Backoff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.stereotype.Component;
import org.springframework.data.redis.core.RedisTemplate;

import java.time.Duration;
import java.util.Objects;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventListener {

    private static final String SENT_KEY_PREFIX = "email:sent:";
    private static final String LOCK_KEY_PREFIX = "email:lock:";

    private static final Duration SENT_TTL = Duration.ofDays(30);
    private static final Duration LOCK_TTL = Duration.ofMinutes(5);

    private final EmailService emailService;
    private final RedisTemplate<String, String> redisTemplate;

    /**
     * Kafka listener xử lý sự kiện order.completed.
     *
     * Retry:
     * - attempts = 3 nghĩa là thử xử lý tối đa 3 lần.
     * - Nếu vẫn thất bại, message sẽ được chuyển sang DLT.
     *
     * DLT:
     * - Topic DLT mặc định có hậu tố .DLT theo cấu hình bên dưới.
     */
    @RetryableTopic(
            attempts = "3",
            backoff = @Backoff(delay = 2000, multiplier = 2.0),
            include = {MailServerException.class},
            dltTopicSuffix = ".DLT",
            retryTopicSuffix = ".retry"
    )
    @KafkaListener(
            topics = "${speedycart.kafka.topics.order-completed}",
            groupId = "email-service",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleOrderCompleted(OrderCompletedEvent event) {
        validateEvent(event);

        String eventId = event.getEventId();
        String sentKey = SENT_KEY_PREFIX + eventId;
        String lockKey = LOCK_KEY_PREFIX + eventId;

        log.info("Received OrderCompletedEvent. eventId={}, orderId={}, customerEmail={}",
                event.getEventId(), event.getOrderId(), maskEmail(event.getCustomerEmail()));

        if (isAlreadySent(sentKey)) {
            log.info("Email already sent. Skip duplicate event. eventId={}, orderId={}",
                    event.getEventId(), event.getOrderId());
            return;
        }

        boolean lockAcquired = acquireProcessingLock(lockKey, eventId);

        if (!lockAcquired) {
            log.warn("Event is being processed by another consumer. Skip current processing. eventId={}, orderId={}",
                    event.getEventId(), event.getOrderId());

            return;
        }

        try {
            emailService.sendOrderConfirmationEmail(event);

            markAsSent(sentKey, eventId);

            log.info("Order confirmation email sent successfully. eventId={}, orderId={}, customerEmail={}",
                    event.getEventId(), event.getOrderId(), maskEmail(event.getCustomerEmail()));

        } catch (MailServerException ex) {
            log.error("Mail server error while sending order confirmation. eventId={}, orderId={}, reason={}",
                    event.getEventId(), event.getOrderId(), ex.getMessage(), ex);

            throw ex;

        } catch (RuntimeException ex) {
            log.error("Unexpected error while sending order confirmation. eventId={}, orderId={}, reason={}",
                    event.getEventId(), event.getOrderId(), ex.getMessage(), ex);

            throw new MailServerException(
                    "Unexpected error while sending email for eventId=" + event.getEventId(),
                    ex
            );

        } finally {
            releaseProcessingLock(lockKey);
        }
    }

    private void validateEvent(OrderCompletedEvent event) {
        if (event == null) {
            throw new InvalidOrderEventException("OrderCompletedEvent must not be null");
        }

        if (isBlank(event.getEventId())) {
            throw new InvalidOrderEventException("Event id must not be blank");
        }

        if (event.getOrderId() == null) {
            throw new InvalidOrderEventException("Order id must not be null");
        }

        if (isBlank(event.getCustomerEmail())) {
            throw new InvalidOrderEventException("Customer email must not be blank");
        }
    }

    private boolean isAlreadySent(String sentKey) {
        Boolean exists = redisTemplate.hasKey(sentKey);
        return Boolean.TRUE.equals(exists);
    }

    private boolean acquireProcessingLock(String lockKey, String eventId) {
        Boolean success = redisTemplate.opsForValue()
                .setIfAbsent(lockKey, "PROCESSING:" + eventId, LOCK_TTL);

        return Boolean.TRUE.equals(success);
    }

    private void markAsSent(String sentKey, String eventId) {
        redisTemplate.opsForValue().set(sentKey, "SENT:" + eventId, SENT_TTL);
    }

    private void releaseProcessingLock(String lockKey) {
        try {
            redisTemplate.delete(lockKey);
        } catch (RuntimeException ex) {
            log.warn("Failed to release Redis processing lock. lockKey={}, reason={}",
                    lockKey, ex.getMessage(), ex);
        }
    }

    @DltHandler
    public void handleDlt(OrderCompletedEvent event) {
        log.error("OrderCompletedEvent moved to DLT after retry exhausted. eventId={}, orderId={}, customerEmail={}",
                event != null ? event.getEventId() : null,
                event != null ? event.getOrderId() : null,
                event != null ? maskEmail(event.getCustomerEmail()) : null);
    }

    private boolean isBlank(String value) {
        return value == null || value.trim().isEmpty();
    }

    private String maskEmail(String email) {
        if (email == null || !email.contains("@")) {
            return "****";
        }

        String[] parts = email.split("@", 2);
        String name = parts[0];
        String domain = parts[1];

        if (name.length() <= 2) {
            return "**@" + domain;
        }

        return name.charAt(0) + "***" + name.charAt(name.length() - 1) + "@" + domain;
    }
}
```

---

## 2.8. KafkaConsumerConfig.java

```java
package com.speedycart.email;

import com.speedycart.events.OrderCompletedEvent;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.HashMap;
import java.util.Map;

@Configuration
@RequiredArgsConstructor
public class KafkaConsumerConfig {

    private final KafkaProperties kafkaProperties;

    @Bean
    public ConsumerFactory<String, OrderCompletedEvent> orderCompletedConsumerFactory() {
        Map<String, Object> props = new HashMap<>(kafkaProperties.buildConsumerProperties());

        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.speedycart.events");
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, OrderCompletedEvent.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        return new DefaultKafkaConsumerFactory<>(
                props,
                new StringDeserializer(),
                new JsonDeserializer<>(OrderCompletedEvent.class, false)
        );
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderCompletedEvent>
    kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, OrderCompletedEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(orderCompletedConsumerFactory());

        return factory;
    }
}
```

---

# 3. Giải thích cách hoạt động của Retry và DLT

`@RetryableTopic` giúp Spring Kafka tạo cơ chế retry cho message xử lý thất bại.

Trong code:

```java
@RetryableTopic(
        attempts = "3",
        backoff = @Backoff(delay = 2000, multiplier = 2.0),
        include = {MailServerException.class},
        dltTopicSuffix = ".DLT",
        retryTopicSuffix = ".retry"
)
```

Ý nghĩa:

- `attempts = "3"`: thử xử lý tối đa 3 lần.
- `backoff = @Backoff(delay = 2000, multiplier = 2.0)`: lần retry sau cách lần trước lâu hơn.
- `include = {MailServerException.class}`: chỉ retry với lỗi Mail Server.
- `dltTopicSuffix = ".DLT"`: nếu retry hết vẫn lỗi, message được chuyển sang topic DLT.
- `@DltHandler`: xử lý message đã vào DLT, thường để log, cảnh báo hoặc lưu lại cho đội vận hành xử lý thủ công.

---

# 4. Giải thích cách Redis chống gửi trùng email

Redis được dùng để lưu trạng thái xử lý event.

## Key 1: email:sent:{eventId}

Key này cho biết email của event đã được gửi thành công.

Ví dụ:

```text
email:sent:evt-123
```

Nếu Kafka gửi lại event `evt-123`, consumer kiểm tra Redis thấy key này đã tồn tại thì bỏ qua, không gửi email nữa.

---

## Key 2: email:lock:{eventId}

Key này tránh nhiều consumer xử lý cùng một event tại cùng thời điểm.

Ví dụ:

```text
email:lock:evt-123
```

Consumer dùng `setIfAbsent` tương đương logic `SET key value NX EX`. Nếu key chưa tồn tại thì consumer lấy được lock và bắt đầu xử lý. Nếu key đã tồn tại, nghĩa là consumer khác đang xử lý.

---

## Luồng chống trùng

1. Kafka gửi event đến Email Service.
2. Consumer kiểm tra `email:sent:{eventId}`.
3. Nếu đã tồn tại, bỏ qua.
4. Nếu chưa tồn tại, consumer cố gắng đặt `email:lock:{eventId}`.
5. Nếu lấy lock thành công, consumer gửi email.
6. Nếu gửi email thành công, set `email:sent:{eventId}`.
7. Nếu Kafka gửi lại event, key `email:sent:{eventId}` giúp bỏ qua event trùng.

---

# 5. Kết luận

Kafka Consumer `OrderEventListener` đã được thiết kế theo hướng production-ready hơn:

- Dùng `@KafkaListener` để consume event.
- Dùng RedisTemplate để chống gửi email trùng.
- Dùng processing lock để tránh nhiều consumer xử lý cùng event.
- Dùng `@RetryableTopic` để retry khi Mail Server lỗi.
- Dùng DLT để lưu message thất bại sau 3 lần retry.
- Dùng `@Slf4j` để ghi log rõ ràng.

Giải pháp này giúp SpeedyCart tách biệt luồng đặt hàng chính khỏi các tác vụ phụ, tăng tốc độ phản hồi API và nâng cao khả năng mở rộng của hệ thống.
