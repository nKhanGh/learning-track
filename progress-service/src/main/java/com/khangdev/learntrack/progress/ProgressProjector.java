package com.khangdev.learntrack.progress;

import com.khangdev.events.LessonCompleted;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
class ProgressProjector {
  record View(int completedCount, int totalLessons, long appliedVersion, String status) {}

  private final JdbcClient db;

  ProgressProjector(JdbcClient db) {
    this.db = db;
  }

  Optional<View> get(UUID id) {
    return db.sql(
            """
      SELECT completed_count,total_lessons,applied_version,
        CASE WHEN completed_count=total_lessons THEN 'COMPLETED'
          WHEN completed_count=0 THEN 'NOT_STARTED' ELSE 'IN_PROGRESS' END AS status
      FROM progress_view WHERE enrollment_id=?
      """)
        .param(id)
        .query(View.class)
        .optional();
  }

  @Transactional
  public String apply(LessonCompleted event) {
    int inserted =
        db.sql(
                "INSERT INTO consumer_inbox(handler,event_id) VALUES ('progress',?::uuid) ON CONFLICT DO NOTHING")
            .param(event.getEventId())
            .update();
    if (inserted == 0) return "duplicate";
    int updated =
        db.sql(
                """
     INSERT INTO progress_view(enrollment_id,completed_count,total_lessons,applied_version)
     VALUES (?::uuid,?,?,?)
     ON CONFLICT(enrollment_id) DO UPDATE SET completed_count=excluded.completed_count,
       total_lessons=excluded.total_lessons, applied_version=excluded.applied_version
     WHERE excluded.applied_version>progress_view.applied_version
     """)
            .params(
                event.getEnrollmentId(),
                event.getCompletedCount(),
                event.getTotalLessons(),
                event.getVersion())
            .update();
    return updated == 0 ? "stale" : "applied";
  }
}
