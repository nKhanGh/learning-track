package com.khangdev.learntrack.enrollment;

import static org.assertj.core.api.Assertions.*;

import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.FlywayException;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

@Tag("component")
@Testcontainers
class DirectPublishMigrationTest {
  @Container
  static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine");

  @Test
  void upgradeProtectsUnsentEventsAndPreservesPublishedHistory() {
    var source =
        new DriverManagerDataSource(
            postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
    Flyway.configure().dataSource(source).target("1").load().migrate();
    var sql = JdbcClient.create(source);
    sql.sql(
            """
      INSERT INTO lesson_completion
      VALUES ('e0000000-0000-0000-0000-000000000001','10000000-0000-0000-0000-000000000001',gen_random_uuid(),1,1,3)
      """)
        .update();
    sql.sql(
            """
      INSERT INTO outbox_event(event_id,enrollment_id,version,payload,trace_id)
      SELECT event_id,enrollment_id,version,'{}',gen_random_uuid() FROM lesson_completion
      """)
        .update();
    var upgrade = Flyway.configure().dataSource(source).load();
    assertThatThrownBy(upgrade::migrate)
        .isInstanceOf(FlywayException.class)
        .hasStackTraceContaining("Resolve pending or failed events");
    assertThat(
            sql.sql("UPDATE outbox_event SET status='PUBLISHED' WHERE status='PENDING'").update())
        .isOne();
    upgrade.migrate();
    assertThat(sql.sql("SELECT count(*) FROM legacy_published_events").query(Long.class).single())
        .isOne();
    assertThat(sql.sql("SELECT to_regclass('outbox_event') IS NULL").query(Boolean.class).single())
        .isTrue();
  }
}
