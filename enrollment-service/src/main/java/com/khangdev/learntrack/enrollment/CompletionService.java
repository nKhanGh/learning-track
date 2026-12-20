package com.khangdev.learntrack.enrollment;

import com.khangdev.events.LessonCompleted;
import java.time.Clock;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
class CompletionService {
  record Result(UUID eventId, long version, int completedCount, int totalLessons) {}

  record Change(Result value, boolean created) {}

  record Enrollment(UUID courseId, int totalLessons, int completedCount, long version) {}

  private final JdbcClient db;
  private final OutboxWriter outbox;
  private final Clock clock;

  CompletionService(JdbcClient db, OutboxWriter outbox, Clock clock) {
    this.db = db;
    this.outbox = outbox;
    this.clock = clock;
  }

  @Transactional
  public Change complete(UUID id, UUID lesson, UUID trace) {
    var current =
        db.sql(
                """
     SELECT course_id,total_lessons,completed_count,version FROM enrollment e
     WHERE e.id=? AND EXISTS (SELECT 1 FROM course_lesson l WHERE l.course_id=e.course_id AND l.lesson_id=?)
     FOR UPDATE
     """)
            .params(id, lesson)
            .query(Enrollment.class)
            .optional()
            .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    var existing =
        db.sql(
                """
     SELECT event_id,version,completed_count,total_lessons FROM lesson_completion
     WHERE enrollment_id=? AND lesson_id=?
     """)
            .params(id, lesson)
            .query(Result.class)
            .optional();
    if (existing.isPresent()) return new Change(existing.get(), false);

    var result =
        new Result(
            UUID.randomUUID(),
            current.version() + 1,
            current.completedCount() + 1,
            current.totalLessons());
    db.sql("UPDATE enrollment SET completed_count=?,version=? WHERE id=?")
        .params(result.completedCount(), result.version(), id)
        .update();
    db.sql(
            """
     INSERT INTO lesson_completion(enrollment_id,lesson_id,event_id,version,completed_count,total_lessons)
     VALUES (?,?,?,?,?,?)
     """)
        .params(
            id,
            lesson,
            result.eventId(),
            result.version(),
            result.completedCount(),
            result.totalLessons())
        .update();
    outbox.record(
        new LessonCompleted(
            result.eventId().toString(),
            "LessonCompleted",
            clock.instant().toString(),
            id.toString(),
            current.courseId().toString(),
            lesson.toString(),
            result.version(),
            result.completedCount(),
            result.totalLessons()),
        trace);
    return new Change(result, true);
  }
}
