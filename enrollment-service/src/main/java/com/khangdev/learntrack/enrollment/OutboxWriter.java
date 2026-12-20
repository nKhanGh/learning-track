package com.khangdev.learntrack.enrollment;

import com.khangdev.events.LessonCompleted;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.*;

@Component
class OutboxWriter {
  private final JdbcClient db;

  OutboxWriter(JdbcClient db) {
    this.db = db;
  }

  @Transactional(propagation = Propagation.MANDATORY)
  public void record(LessonCompleted event, UUID trace) {
    db.sql(
            """
     INSERT INTO outbox_event(event_id,enrollment_id,version,payload,trace_id)
     VALUES (?::uuid,?::uuid,?,?::jsonb,?)
     """)
        .params(
            event.getEventId(),
            event.getEnrollmentId(),
            event.getVersion(),
            event.toString(),
            trace)
        .update();
  }
}
