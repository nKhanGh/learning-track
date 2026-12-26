package com.khangdev.learntrack.enrollment;

import jakarta.persistence.*;
import java.util.UUID;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.NoArgsConstructor;

@Entity
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@AllArgsConstructor(access = AccessLevel.PACKAGE)
class LessonCompletion {
  @Embeddable
  record Id(UUID enrollmentId, UUID lessonId) {}

  @EmbeddedId private Id id;
  private UUID eventId;
  private long version;
  private int completedCount;
  private int totalLessons;

  CompletionService.Result snapshot() {
    return new CompletionService.Result(eventId, version, completedCount, totalLessons);
  }
}
