package com.khangdev.learntrack.badge;

import com.khangdev.events.CourseEvents.CourseCompleted;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
class BadgeIssuer {
  record Badge(String badgeType, UUID eventId, OffsetDateTime issuedAt) {}

  private final JdbcClient db;

  BadgeIssuer(JdbcClient db) {
    this.db = db;
  }

  @Transactional
  public String issue(CourseCompleted course) {
    int fresh =
        db.sql(
                "INSERT INTO consumer_inbox(handler,event_id) VALUES ('badge',?::uuid) ON CONFLICT DO NOTHING")
            .param(course.getEventId())
            .update();
    if (fresh == 0) return "duplicate";
    int rows =
        db.sql(
                """
      INSERT INTO badge(enrollment_id,badge_type,event_id) VALUES (?::uuid,'COURSE_FINISHER',?::uuid)
      ON CONFLICT DO NOTHING
      """)
            .params(course.getEnrollmentId(), course.getEventId())
            .update();
    return rows == 1 ? "issued" : "already-earned";
  }

  List<Badge> find(UUID id) {
    return db.sql("SELECT badge_type,event_id,issued_at FROM badge WHERE enrollment_id=?")
        .param(id)
        .query(Badge.class)
        .list();
  }
}
