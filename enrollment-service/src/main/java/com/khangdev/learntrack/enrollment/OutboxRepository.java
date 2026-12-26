package com.khangdev.learntrack.enrollment;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.NativeQuery;
import org.springframework.data.repository.Repository;
import org.springframework.transaction.annotation.Transactional;

interface OutboxRepository extends Repository<OutboxEvent, UUID> {
  long countByStatus(String status);

  @NativeQuery(
      """
      SELECT o.* FROM outbox_event o
      WHERE status='PENDING' AND next_attempt_at<=now()
        AND NOT EXISTS (SELECT 1 FROM outbox_event earlier
          WHERE earlier.enrollment_id=o.enrollment_id AND earlier.version<o.version
            AND earlier.status<>'PUBLISHED')
      ORDER BY next_attempt_at, event_id LIMIT 50
      """)
  List<OutboxEvent> findReady();

  @Transactional
  @Modifying
  @NativeQuery("UPDATE outbox_event SET status='PUBLISHED', last_error=NULL WHERE event_id=:id")
  void markPublished(UUID id);

  @Transactional
  @Modifying
  @NativeQuery(
      """
      UPDATE outbox_event SET attempts=attempts+1, last_error=:error,
        status=CASE WHEN attempts>=9 THEN 'FAILED' ELSE 'PENDING' END,
        next_attempt_at=now()+least(60,power(2,attempts))*interval '1 second'
      WHERE event_id=:id
      """)
  void markFailure(UUID id, String error);
}
