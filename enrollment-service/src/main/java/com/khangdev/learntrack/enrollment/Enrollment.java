package com.khangdev.learntrack.enrollment;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import java.util.UUID;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

@Entity
@NoArgsConstructor(access = AccessLevel.PROTECTED)
class Enrollment {
  @Id private UUID id;
  @Getter private UUID courseId;
  private int totalLessons;
  private int completedCount;
  private long version;

  LessonCompletion complete(LessonCompletion.Id key) {
    return new LessonCompletion(key, UUID.randomUUID(), ++version, ++completedCount, totalLessons);
  }
}
