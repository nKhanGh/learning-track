package com.khangdev.learntrack.enrollment;

import com.khangdev.events.LessonCompleted;
import jakarta.persistence.EntityManager;
import java.time.Clock;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
class CompletionService {
  record Result(UUID eventId, long version, int completedCount, int totalLessons) {}

  record Change(Result value, boolean created) {}

  private final EnrollmentRepository enrollments;
  private final EntityManager entities;
  private final OutboxWriter outbox;
  private final Clock clock;

  CompletionService(
      EnrollmentRepository enrollments, EntityManager entities, OutboxWriter outbox, Clock clock) {
    this.enrollments = enrollments;
    this.entities = entities;
    this.outbox = outbox;
    this.clock = clock;
  }

  @Transactional
  public Change complete(UUID id, UUID lesson, UUID trace) {
    var current =
        enrollments
            .lockForCompletion(id, lesson)
            .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    var key = new LessonCompletion.Id(id, lesson);
    var existing = entities.find(LessonCompletion.class, key);
    if (existing != null) return new Change(existing.snapshot(), false);

    var completion = current.complete(key);
    entities.persist(completion);
    var result = completion.snapshot();
    outbox.record(
        new LessonCompleted(
            result.eventId().toString(),
            "LessonCompleted",
            clock.instant().toString(),
            id.toString(),
            current.courseId.toString(),
            lesson.toString(),
            result.version(),
            result.completedCount(),
            result.totalLessons()),
        trace);
    return new Change(result, true);
  }
}
