package com.khangdev.learntrack.badge;

import static org.assertj.core.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import com.khangdev.events.*;
import com.khangdev.events.CourseEvents.CourseCompleted;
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
class BadgeDatabaseTest {
  @Container
  static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine");

  @DynamicPropertySource
  static void db(DynamicPropertyRegistry props) {
    props.add("spring.datasource.url", postgres::getJdbcUrl);
    props.add("spring.datasource.username", postgres::getUsername);
    props.add("spring.datasource.password", postgres::getPassword);
  }

  @Autowired BadgeIssuer issuer;

  @Test
  void concurrentDeliveriesReturnOneBadgeOnlyForTheirOwner(@Autowired BadgeController controller)
      throws Exception {
    var id = UUID.randomUUID();
    var event =
        CourseCompleted.newBuilder()
            .setEventId(UUID.randomUUID().toString())
            .setEnrollmentId(id.toString())
            .build();
    var start = new CyclicBarrier(2);
    Callable<String> worker =
        () -> {
          start.await(5, TimeUnit.SECONDS);
          return issuer.issue(event);
        };
    try (var pool = Executors.newFixedThreadPool(2)) {
      var first = pool.submit(worker);
      var second = pool.submit(worker);
      assertThat(
              java.util.List.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS)))
          .containsExactlyInAnyOrder("issued", "duplicate");
    }
    var mvc = MockMvcBuilders.standaloneSetup(controller).build();
    String path = "/api/v1/enrollments/{id}/badges";
    mvc.perform(get(path, id))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.length()").value(1))
        .andExpect(jsonPath("$[0].issuedAt").isNotEmpty())
        .andExpect(jsonPath("$[0].eventId").value(event.getEventId()))
        .andExpect(jsonPath("$[0].badgeType").value("COURSE_FINISHER"));
    mvc.perform(get(path, UUID.randomUUID()))
        .andExpect(status().isOk())
        .andExpect(content().json("[]"));
  }

  @Test
  void businessKeyIsUniqueEvenWithTwoDifferentEventIds() {
    UUID id = UUID.randomUUID();
    var first =
        CourseCompleted.newBuilder()
            .setEventId(UUID.randomUUID().toString())
            .setEnrollmentId(id.toString())
            .build();
    assertThat(issuer.issue(first)).isEqualTo("issued");
    assertThat(issuer.issue(first)).isEqualTo("duplicate");
    assertThat(issuer.issue(first.toBuilder().setEventId(UUID.randomUUID().toString()).build()))
        .isEqualTo("already-earned");
    assertThat(issuer.find(id))
        .singleElement()
        .satisfies(
            badge -> {
              assertThat(badge.eventId().toString()).isEqualTo(first.getEventId());
              assertThat(badge.issuedAt()).isNotNull();
            });
  }
}
