package com.khangdev.learntrack.enrollment;

import static org.assertj.core.api.Assertions.*;

import java.util.UUID;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

@org.junit.jupiter.api.Tag("component")
@Testcontainers
@SpringBootTest(properties = {"app.outbox.enabled=false", "spring.main.web-application-type=none"})
class CompletionDatabaseTest {
  @Container
  static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine");

  @DynamicPropertySource
  static void db(DynamicPropertyRegistry props) {
    props.add("spring.datasource.url", postgres::getJdbcUrl);
    props.add("spring.datasource.username", postgres::getUsername);
    props.add("spring.datasource.password", postgres::getPassword);
  }

  @Autowired CompletionService service;
  @Autowired JdbcClient db;
  @Autowired jakarta.persistence.EntityManager entities;
  @Autowired TransactionTemplate tx;
  static final UUID LESSON = UUID.fromString("10000000-0000-0000-0000-000000000001");

  @Test
  void duplicateRequestsRaceForTheSameRow() throws Exception {
    var enrollment = UUID.fromString("e0000000-0000-0000-0000-000000000001");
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
    assertThat(count(enrollment, "outbox_event")).isEqualTo(1);
    assertThat(count(enrollment, "lesson_completion")).isEqualTo(1);
  }

  @Test
  void differentLessonsOnTheSameEnrollmentGetConsecutiveVersions() throws Exception {
    var id = UUID.fromString("e0000000-0000-0000-0000-000000000003");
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
    assertThat(count(id, "outbox_event")).isEqualTo(2);
  }

  @Test
  void rollbackLeavesNoCompletionOrEvent() {
    var enrollment = UUID.fromString("e0000000-0000-0000-0000-000000000002");
    tx.executeWithoutResult(
        status -> {
          service.complete(enrollment, LESSON, UUID.randomUUID());
          entities.flush();
          assertThat(count(enrollment, "outbox_event")).isEqualTo(1);
          status.setRollbackOnly();
        });
    assertThat(count(enrollment, "outbox_event")).isZero();
    assertThat(count(enrollment, "lesson_completion")).isZero();
    assertThat(
            db.sql("SELECT version FROM enrollment WHERE id=?")
                .param(enrollment)
                .query(Long.class)
                .single())
        .isZero();
  }

  long count(UUID enrollment, String table) {
    return db.sql("SELECT count(*) FROM " + table + " WHERE enrollment_id=?")
        .param(enrollment)
        .query(Long.class)
        .single();
  }
}
