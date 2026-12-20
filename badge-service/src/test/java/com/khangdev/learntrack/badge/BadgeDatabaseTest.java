package com.khangdev.learntrack.badge;

import static org.assertj.core.api.Assertions.*;

import com.khangdev.events.*;
import com.khangdev.events.CourseEvents.CourseCompleted;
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
    assertThat(issuer.find(id)).hasSize(1);
  }
}
