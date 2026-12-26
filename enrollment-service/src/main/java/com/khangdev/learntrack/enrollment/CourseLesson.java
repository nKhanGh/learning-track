package com.khangdev.learntrack.enrollment;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import java.util.UUID;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;

@Entity
@NoArgsConstructor(access = AccessLevel.PROTECTED)
class CourseLesson {
  @Id private UUID lessonId;
  private UUID courseId;
}
