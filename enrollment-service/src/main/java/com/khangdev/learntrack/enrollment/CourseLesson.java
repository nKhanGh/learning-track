package com.khangdev.learntrack.enrollment;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import java.util.UUID;

@Entity
class CourseLesson {
  @Id private UUID lessonId;
  private UUID courseId;

  protected CourseLesson() {}
}
