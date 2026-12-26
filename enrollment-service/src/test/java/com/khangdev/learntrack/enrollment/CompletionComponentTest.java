package com.khangdev.learntrack.enrollment;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import com.khangdev.events.EventCodec;
import com.khangdev.events.Topics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.*;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.context.WebApplicationContext;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

@Tag("component")
@SpringBootTest(properties = "app.outbox.enabled=false")
@ExtendWith(MockitoExtension.class)
@Testcontainers
@Transactional
class CompletionComponentTest {
  @Container
  static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine");

  @DynamicPropertySource
  static void database(DynamicPropertyRegistry props) {
    props.add("spring.datasource.url", postgres::getJdbcUrl);
    props.add("spring.datasource.username", postgres::getUsername);
    props.add("spring.datasource.password", postgres::getPassword);
  }

  private static final String ENDPOINT = "/api/v1/enrollments/{id}/lessons/{lesson}/completion";
  private static final String E1 = "e0000000-0000-0000-0000-000000000001";
  private static final String E2 = "e0000000-0000-0000-0000-000000000002";
  private static final String L1 = "10000000-0000-0000-0000-000000000001";
  private static final String L2 = "10000000-0000-0000-0000-000000000002";

  @Autowired JdbcClient db;
  @Autowired OutboxRepository outbox;
  @Autowired jakarta.persistence.EntityManager entities;
  @Mock KafkaTemplate<String, byte[]> kafka;
  @Captor ArgumentCaptor<ProducerRecord<String, byte[]>> records;
  private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
  private MockMvc mvc;
  private EventCodec codec;
  private OutboxRelay relay;

  @BeforeEach
  void setUp(@Autowired WebApplicationContext context) {
    mvc = MockMvcBuilders.webAppContextSetup(context).build();
    codec = new EventCodec("mock://outbox", true);
    relay = new OutboxRelay(outbox, codec, kafka, metrics);
  }

  @AfterEach
  void tearDown() {
    codec.close();
    metrics.close();
  }

  @Test
  void duplicatePutReturnsTheOriginalSnapshotEvenWhenTheStudentHasMovedOn() throws Exception {
    var first =
        mvc.perform(put(ENDPOINT, E1, L1))
            .andExpect(status().isCreated())
            .andExpect(header().exists("X-Trace-Id"))
            .andExpect(jsonPath("$.version").value(1))
            .andReturn()
            .getResponse();
    mvc.perform(put(ENDPOINT, E1, L2))
        .andExpect(status().isCreated())
        .andExpect(jsonPath("$.completedCount").value(2));
    mvc.perform(put(ENDPOINT, E1, L1))
        .andExpect(status().isOk())
        .andExpect(content().json(first.getContentAsString()));
    assertThat(metrics.get("outbox.pending").gauge().value()).isEqualTo(2);
    verifyNoInteractions(kafka);

    acknowledgeSends();
    relay.publish();
    assertThat(states(E1)).containsExactly("PUBLISHED", "PENDING");
    relay.publish();
    assertThat(states(E1)).containsExactly("PUBLISHED", "PUBLISHED");
    verify(kafka, times(2)).send(records.capture());
    var out = records.getAllValues().getFirst();
    assertThat(out.topic()).isEqualTo(Topics.PROGRESS);
    assertThat(out.key()).isEqualTo(E1);
    assertThat(EventCodec.header(out.headers(), "traceId", ""))
        .isEqualTo(first.getHeader("X-Trace-Id"));
    var snapshot = codec.lesson(E1, out.value());
    assertThat(snapshot.getLessonId()).isEqualTo(L1);
    assertThat(snapshot.getEventId())
        .isEqualTo(EventCodec.header(out.headers(), "correlationId", ""));
    assertThat(snapshot.getVersion()).isEqualTo(1);
    assertThat(codec.lesson(E1, records.getAllValues().getLast().value()).getVersion())
        .isEqualTo(2);
  }

  @Test
  void rejectedRequestsLeaveNoOutboxRows() throws Exception {
    mvc.perform(put(ENDPOINT, "bad-id", L1))
        .andExpect(status().isBadRequest())
        .andExpect(jsonPath("$.code").value("INVALID_ID"))
        .andExpect(jsonPath("$.traceId").isNotEmpty());
    mvc.perform(put(ENDPOINT, E1, UUID.randomUUID()))
        .andExpect(status().isNotFound())
        .andExpect(jsonPath("$.code").value("NOT_FOUND"));
    mvc.perform(put(ENDPOINT, UUID.randomUUID(), L1)).andExpect(status().isNotFound());
    assertThat(metrics.get("outbox.pending").gauge().value()).isZero();
  }

  @Test
  void failedSendReschedulesTheSameEventBeforeAllowingNewerVersions() throws Exception {
    mvc.perform(put(ENDPOINT, E1, L1)).andExpect(status().isCreated());
    mvc.perform(put(ENDPOINT, E1, L2)).andExpect(status().isCreated());
    when(kafka.send(ArgumentMatchers.<ProducerRecord<String, byte[]>>any()))
        .thenReturn(
            CompletableFuture.failedFuture(new IllegalStateException("test broker timeout")))
        .thenAnswer(invocation -> ack(invocation.getArgument(0)));
    relay.publish();
    assertThat(
            db.sql(
                    "SELECT attempts=1 AND next_attempt_at>now() AND last_error LIKE '%test broker timeout%' FROM outbox_event WHERE version=1")
                .query(Boolean.class)
                .single())
        .isTrue();
    relay.publish();
    verify(kafka).send(records.capture());
    assertThat(states(E1)).containsExactly("PENDING", "PENDING");
    var initial = records.getValue();
    db.sql("UPDATE outbox_event SET next_attempt_at=now() WHERE version=1").update();
    relay.publish();
    assertThat(states(E1)).containsExactly("PUBLISHED", "PENDING");
    verify(kafka, times(2)).send(records.capture());
    assertThat(records.getValue().value()).isEqualTo(initial.value());
    assertThat(metrics.get("outbox.errors").counter().count()).isEqualTo(1);
  }

  @Test
  void lastAttemptBlocksOnlyTheFailedKey() throws Exception {
    mvc.perform(put(ENDPOINT, E1, L1)).andExpect(status().isCreated());
    mvc.perform(put(ENDPOINT, E1, L2)).andExpect(status().isCreated());
    entities.flush();
    db.sql("UPDATE outbox_event SET attempts=9 WHERE version=1").update();
    mvc.perform(put(ENDPOINT, E2, L1)).andExpect(status().isCreated());
    when(kafka.send(ArgumentMatchers.<ProducerRecord<String, byte[]>>any()))
        .thenAnswer(
            invocation -> {
              ProducerRecord<String, byte[]> record = invocation.getArgument(0);
              return E1.equals(record.key())
                  ? CompletableFuture.failedFuture(new IllegalStateException("unavailable"))
                  : ack(record);
            });
    relay.publish();
    relay.publish();
    assertThat(states(E1)).containsExactly("FAILED", "PENDING");
    assertThat(states(E2)).containsExactly("PUBLISHED");
    assertThat(metrics.get("outbox.failed").gauge().value()).isEqualTo(1);
    verify(kafka, times(2)).send(records.capture());
  }

  private java.util.List<String> states(String id) {
    return db.sql("SELECT status FROM outbox_event WHERE enrollment_id=? ORDER BY version")
        .param(UUID.fromString(id))
        .query(String.class)
        .list();
  }

  private void acknowledgeSends() {
    when(kafka.send(ArgumentMatchers.<ProducerRecord<String, byte[]>>any()))
        .thenAnswer(i -> ack(i.getArgument(0)));
  }

  private CompletableFuture<SendResult<String, byte[]>> ack(ProducerRecord<String, byte[]> record) {
    var metadata =
        new RecordMetadata(
            new TopicPartition(record.topic(), 0), 1L, 0, 0L, 0, record.value().length);
    return CompletableFuture.completedFuture(new SendResult<>(record, metadata));
  }
}
