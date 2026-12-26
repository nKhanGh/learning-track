package com.khangdev.learntrack.enrollment;

import com.khangdev.events.LessonCompleted;
import jakarta.persistence.*;
import java.util.UUID;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

@Entity
class OutboxEvent {
  @Id UUID eventId;
  UUID enrollmentId;
  long version;

  @JdbcTypeCode(SqlTypes.JSON)
  String payload;

  UUID traceId;

  @Column(insertable = false, updatable = false)
  String status;

  protected OutboxEvent() {}

  OutboxEvent(LessonCompleted event, UUID trace) {
    eventId = UUID.fromString(event.getEventId());
    enrollmentId = UUID.fromString(event.getEnrollmentId());
    version = event.getVersion();
    payload = event.toString();
    traceId = trace;
  }
}
