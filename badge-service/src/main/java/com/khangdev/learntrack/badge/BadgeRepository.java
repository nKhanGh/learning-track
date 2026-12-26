package com.khangdev.learntrack.badge;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.NativeQuery;
import org.springframework.data.repository.Repository;

interface BadgeRepository extends Repository<EarnedBadge, EarnedBadge.Id> {
  List<EarnedBadge> findByIdEnrollmentId(UUID enrollmentId);

  @Modifying
  @NativeQuery(
      """
      INSERT INTO consumer_inbox(handler, event_id) VALUES ('badge', :eventId)
      ON CONFLICT DO NOTHING
      """)
  int claim(UUID eventId);

  @Modifying
  @NativeQuery(
      """
      INSERT INTO badge(enrollment_id, badge_type, event_id) VALUES (:id, 'COURSE_FINISHER', :eventId)
      ON CONFLICT DO NOTHING
      """)
  int issueIfAbsent(UUID id, UUID eventId);
}
