package com.khangdev.learntrack.progress;

import static org.assertj.core.api.Assertions.*;

import com.khangdev.events.*;
import java.util.UUID;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

@Testcontainers
@SpringBootTest(
    properties = {
      "spring.kafka.listener.auto-startup=false",
      "spring.main.web-application-type=none"
    })
class ProgressDatabaseTest {
  @Container
  static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine");

  @DynamicPropertySource
  static void db(DynamicPropertyRegistry props) {
    props.add("spring.datasource.url", postgres::getJdbcUrl);
    props.add("spring.datasource.username", postgres::getUsername);
    props.add("spring.datasource.password", postgres::getPassword);
  }

  @Autowired ProgressProjector projector;

  @Test
  void duplicateAndLateSnapshotsCannotRegressView() {
    UUID id = UUID.randomUUID();
    var finalEvent =
        new LessonCompleted(
            UUID.randomUUID().toString(),
            "LessonCompleted",
            "2026-01-01T00:00:00Z",
            id.toString(),
            "c",
            "l",
            3L,
            3,
            3);
    assertThat(projector.apply(finalEvent)).isEqualTo("applied");
    assertThat(projector.apply(finalEvent)).isEqualTo("duplicate");
    var old =
        LessonCompleted.newBuilder(finalEvent)
            .setVersion(1L)
            .setCompletedCount(1)
            .setEventId(UUID.randomUUID().toString())
            .build();
    assertThat(projector.apply(old)).isEqualTo("stale");
    assertThat(projector.get(id)).contains(new ProgressProjector.View(3, 3, 3, "COMPLETED"));
  }
}
