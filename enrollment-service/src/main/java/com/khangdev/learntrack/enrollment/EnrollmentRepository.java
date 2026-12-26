package com.khangdev.learntrack.enrollment;

import jakarta.persistence.LockModeType;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;

interface EnrollmentRepository extends Repository<Enrollment, UUID> {
  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query(
      """
      select e from Enrollment e where e.id = :id and exists (
        select 1 from CourseLesson l where l.courseId = e.courseId and l.lessonId = :lesson)
      """)
  Optional<Enrollment> lockForCompletion(UUID id, UUID lesson);
}
