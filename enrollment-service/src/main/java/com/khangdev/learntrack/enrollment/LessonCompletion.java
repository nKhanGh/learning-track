package com.khangdev.learntrack.enrollment;

import jakarta.persistence.*;
import java.util.UUID;

@Entity
class LessonCompletion {
  @Embeddable
  record Id(UUID enrollmentId, UUID lessonId) {}

  @EmbeddedId private Id id;
  private UUID eventId;
  private long version;
  private int completedCount;
  private int totalLessons;

  protected LessonCompletion() {}

  LessonCompletion(Id id, UUID eventId, long version, int completedCount, int totalLessons) {
    this.id = id;
    this.eventId = eventId;
    this.version = version;
    this.completedCount = completedCount;
    this.totalLessons = totalLessons;
  }

  CompletionService.Result snapshot() {
    return new CompletionService.Result(eventId, version, completedCount, totalLessons);
  }
}
