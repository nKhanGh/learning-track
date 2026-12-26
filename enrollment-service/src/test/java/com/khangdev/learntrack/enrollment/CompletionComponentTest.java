package com.khangdev.learntrack.enrollment;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import com.khangdev.events.EventCodec;
import com.khangdev.events.Topics;
import java.util.UUID;
import java.util.concurrent.*;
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
import org.springframework.test.context.bean.override.convention.TestBean;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

@Tag("component")
@SpringBootTest(
    properties =
        "spring.autoconfigure.exclude=org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration")
@ExtendWith(MockitoExtension.class)
@Testcontainers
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
  @Autowired CompletionService service;

  @MockitoBean KafkaTemplate<String, byte[]> kafka;

  @TestBean(methodName = "testCodec")
  EventCodec eventCodec;

  @Captor ArgumentCaptor<ProducerRecord<String, byte[]>> records;
  private MockMvc mvc;

  static EventCodec testCodec() {
    return new EventCodec("mock://direct-publish", true);
  }

  @BeforeEach
  void setUp(@Autowired WebApplicationContext context) {
    mvc = MockMvcBuilders.webAppContextSetup(context).build();
  }

  @Test
  void duplicatePutReturnsTheOriginalSnapshotEvenWhenTheStudentHasMovedOn() throws Exception {
    acknowledgeSends();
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
    verify(kafka, times(2)).send(records.capture());
    var out = records.getAllValues().getFirst();
    assertThat(out.topic()).isEqualTo(Topics.PROGRESS);
    assertThat(out.key()).isEqualTo(E1);
    assertThat(EventCodec.header(out.headers(), "traceId", ""))
        .isEqualTo(first.getHeader("X-Trace-Id"));
    var snapshot = eventCodec.lesson(E1, out.value());
    assertThat(snapshot.getLessonId()).isEqualTo(L1);
    assertThat(snapshot.getEventId())
        .isEqualTo(EventCodec.header(out.headers(), "correlationId", ""));
    assertThat(snapshot.getVersion()).isEqualTo(1);
    assertThat(eventCodec.lesson(E1, records.getAllValues().getLast().value()).getVersion())
        .isEqualTo(2);
  }

  @Test
  void rejectedRequestsNeverSend() throws Exception {
    mvc.perform(put(ENDPOINT, "bad-id", L1))
        .andExpect(status().isBadRequest())
        .andExpect(jsonPath("$.code").value("INVALID_ID"))
        .andExpect(jsonPath("$.traceId").isNotEmpty());
    mvc.perform(put(ENDPOINT, E1, UUID.randomUUID()))
        .andExpect(status().isNotFound())
        .andExpect(jsonPath("$.code").value("NOT_FOUND"));
    mvc.perform(put(ENDPOINT, UUID.randomUUID(), L1)).andExpect(status().isNotFound());
    verify(kafka, never()).send(ArgumentMatchers.<ProducerRecord<String, byte[]>>any());
  }

  @Test
  void brokerFailureRollsBackAndSamePutCanRetry() throws Exception {
    when(kafka.send(ArgumentMatchers.<ProducerRecord<String, byte[]>>any()))
        .thenReturn(
            CompletableFuture.failedFuture(
                new org.apache.kafka.common.errors.NotEnoughReplicasException("ISR")))
        .thenAnswer(i -> ack(i.getArgument(0)));
    var response =
        mvc.perform(put(ENDPOINT, E2, L1))
            .andExpect(status().isServiceUnavailable())
            .andExpect(jsonPath("$.code").value("PUBLISH_UNCONFIRMED"))
            .andReturn()
            .getResponse();
    assertThat(response.getHeader("X-Trace-Id")).isNotBlank();
    assertThat(response.getContentAsString()).contains(response.getHeader("X-Trace-Id"));
    assertUnchanged(E2);
    mvc.perform(put(ENDPOINT, E2, L1))
        .andExpect(status().isCreated())
        .andExpect(jsonPath("$.version").value(1));
    mvc.perform(put(ENDPOINT, E2, L1)).andExpect(status().isOk());
    verify(kafka, times(2)).send(records.capture());
  }

  @Test
  void synchronousSendErrorAlsoRollsBack() throws Exception {
    String id = "e0000000-0000-0000-0000-000000000005";
    when(kafka.send(ArgumentMatchers.<ProducerRecord<String, byte[]>>any()))
        .thenThrow(new org.apache.kafka.common.errors.TimeoutException("metadata unavailable"));
    mvc.perform(put(ENDPOINT, id, L1)).andExpect(status().isServiceUnavailable());
    assertUnchanged(id);
  }

  @Test
  void noCommitOrResponseUntilBrokerConfirms() throws Exception {
    String id = "e0000000-0000-0000-0000-000000000006";
    var sent = new CompletableFuture<ProducerRecord<String, byte[]>>();
    var pending = new CompletableFuture<SendResult<String, byte[]>>();
    when(kafka.send(ArgumentMatchers.<ProducerRecord<String, byte[]>>any()))
        .thenAnswer(
            i -> {
              sent.complete(i.getArgument(0));
              return pending;
            });
    try (var pool = Executors.newSingleThreadExecutor()) {
      var request = pool.submit(() -> mvc.perform(put(ENDPOINT, id, L1)));
      var record = sent.get(5, TimeUnit.SECONDS);
      try {
        assertThat(request.isDone()).isFalse();
        assertUnchanged(id);
      } finally {
        pending.complete(ack(record).join());
      }
      request.get(5, TimeUnit.SECONDS).andExpect(status().isCreated());
    }
  }

  @Test
  void databaseRollbackAfterAckCannotUndoTheSend(
      @Autowired org.springframework.transaction.support.TransactionTemplate tx) {
    var id = "e0000000-0000-0000-0000-000000000007";
    acknowledgeSends();
    tx.executeWithoutResult(
        status -> {
          service.complete(UUID.fromString(id), LESSON, UUID.randomUUID());
          status.setRollbackOnly();
        });
    assertUnchanged(id);
    verify(kafka).send(records.capture());
    assertThat(records.getValue().key()).isEqualTo(id);
  }

  @Test
  void interruptedWaitRestoresInterruptAndRollsBack() {
    String id = "e0000000-0000-0000-0000-000000000008";
    when(kafka.send(ArgumentMatchers.<ProducerRecord<String, byte[]>>any()))
        .thenAnswer(
            i -> {
              Thread.currentThread().interrupt();
              return new CompletableFuture<>();
            });
    try {
      assertThatThrownBy(() -> service.complete(UUID.fromString(id), LESSON, UUID.randomUUID()))
          .isInstanceOf(CompletionService.PublishFailure.class)
          .hasCauseInstanceOf(InterruptedException.class);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      Thread.interrupted();
    }
    assertUnchanged(id);
  }

  private void assertUnchanged(String id) {
    assertThat(
            db.sql(
                    """
        SELECT version=0 AND completed_count=0 AND NOT EXISTS (
          SELECT 1 FROM lesson_completion WHERE enrollment_id=e.id)
        FROM enrollment e WHERE id=?
        """)
                .param(UUID.fromString(id))
                .query(Boolean.class)
                .single())
        .isTrue();
  }

  static final UUID LESSON = UUID.fromString("10000000-0000-0000-0000-000000000001");

  @Test
  void duplicateRequestsRaceForTheSameRow() throws Exception {
    var enrollment = UUID.fromString("e0000000-0000-0000-0000-000000000004");
    acknowledgeSends();
    var barrier = new CyclicBarrier(2);
    Callable<CompletionService.Change> request =
        () -> {
          barrier.await(5, TimeUnit.SECONDS);
          return service.complete(enrollment, LESSON, UUID.randomUUID());
        };
    try (var threads = Executors.newFixedThreadPool(2)) {
      var a = threads.submit(request);
      var b = threads.submit(request);
      var first = a.get(10, TimeUnit.SECONDS);
      var second = b.get(10, TimeUnit.SECONDS);
      assertThat(first.created()).isNotEqualTo(second.created());
      assertThat(first.value()).isEqualTo(second.value());
    }
    verify(kafka).send(records.capture());
    assertThat(records.getValue().key()).isEqualTo(enrollment.toString());
  }

  @Test
  void differentLessonsOnTheSameEnrollmentGetConsecutiveVersions() throws Exception {
    var id = UUID.fromString("e0000000-0000-0000-0000-000000000003");
    acknowledgeSends();
    var otherLesson = UUID.fromString("10000000-0000-0000-0000-000000000002");
    var start = new CyclicBarrier(2);
    try (var pool = Executors.newFixedThreadPool(2)) {
      var results =
          java.util.stream.Stream.of(LESSON, otherLesson)
              .map(
                  lesson ->
                      pool.submit(
                          () -> {
                            start.await(5, TimeUnit.SECONDS);
                            return service.complete(id, lesson, UUID.randomUUID()).value();
                          }))
              .toList();
      var first = results.getFirst().get(10, TimeUnit.SECONDS);
      var second = results.getLast().get(10, TimeUnit.SECONDS);
      assertThat(java.util.List.of(first, second))
          .extracting(CompletionService.Result::version, CompletionService.Result::completedCount)
          .containsExactlyInAnyOrder(tuple(1L, 1), tuple(2L, 2));
    }
    verify(kafka, times(2)).send(records.capture());
    assertThat(records.getAllValues())
        .extracting(r -> eventCodec.lesson(r.key(), r.value()).getVersion())
        .containsExactly(1L, 2L);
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
