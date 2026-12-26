package com.khangdev.learntrack.enrollment;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import java.util.UUID;

@Entity
class Enrollment {
  @Id private UUID id;
  UUID courseId;
  private int totalLessons;
  private int completedCount;
  private long version;

  protected Enrollment() {}

  LessonCompletion complete(LessonCompletion.Id key) {
    return new LessonCompletion(key, UUID.randomUUID(), ++version, ++completedCount, totalLessons);
  }
}
