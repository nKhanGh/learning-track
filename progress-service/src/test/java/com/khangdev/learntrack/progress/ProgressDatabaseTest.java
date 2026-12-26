package com.khangdev.learntrack.progress;

import static org.assertj.core.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import com.khangdev.events.*;
import java.util.UUID;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

@org.junit.jupiter.api.Tag("component")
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
  void seededEnrollmentHasNotStarted() {
    var id = UUID.fromString("e0000000-0000-0000-0000-000000000001");
    assertThat(projector.get(id)).contains(new ProgressProjector.View(0, 3, 0, "NOT_STARTED"));
  }

  @Test
  void databaseFailureRollsBackInboxSoTheSameEventCanBeRetried(
      @Autowired ProgressController controller) throws Exception {
    var mvc = MockMvcBuilders.standaloneSetup(controller).build();
    String path = "/api/v1/enrollments/{id}/progress";
    UUID id = UUID.randomUUID();
    var event =
        new LessonCompleted(
            UUID.randomUUID().toString(),
            "LessonCompleted",
            "2026-01-01T00:00:00Z",
            id.toString(),
            "c",
            "l",
            1L,
            4,
            3);
    // Enter below the codec to trigger the real database CHECK constraint.
    assertThatThrownBy(() -> projector.apply(event))
        .isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class);
    mvc.perform(get(path, id))
        .andExpect(status().isNotFound())
        .andExpect(jsonPath("$.code").value("PROGRESS_NOT_FOUND"));
    event.setCompletedCount(1);
    assertThat(projector.apply(event)).isEqualTo("applied");
    mvc.perform(get(path, id))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.status").value("IN_PROGRESS"))
        .andExpect(jsonPath("$.appliedVersion").value(1));
  }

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
