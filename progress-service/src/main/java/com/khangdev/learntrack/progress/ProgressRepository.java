package com.khangdev.learntrack.progress;

import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.NativeQuery;
import org.springframework.data.repository.Repository;

interface ProgressRepository extends Repository<ProgressView, UUID> {
  Optional<ProgressView> findById(UUID id);

  @Modifying
  @NativeQuery(
      """
      INSERT INTO consumer_inbox(handler, event_id) VALUES ('progress', :eventId)
      ON CONFLICT DO NOTHING
      """)
  int claim(UUID eventId);

  @Modifying
  @NativeQuery(
      """
      INSERT INTO progress_view(enrollment_id, completed_count, total_lessons, applied_version)
      VALUES (:id, :completed, :total, :version)
      ON CONFLICT(enrollment_id) DO UPDATE SET completed_count=excluded.completed_count,
        total_lessons=excluded.total_lessons, applied_version=excluded.applied_version
      WHERE excluded.applied_version > progress_view.applied_version
      """)
  int applyIfNewer(UUID id, int completed, int total, long version);
}
