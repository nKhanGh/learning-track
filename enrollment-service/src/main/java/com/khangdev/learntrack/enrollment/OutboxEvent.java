package com.khangdev.learntrack.enrollment;

import com.khangdev.events.LessonCompleted;
import jakarta.persistence.*;
import java.util.UUID;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

@Entity
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
class OutboxEvent {
  @Id private UUID eventId;
  private UUID enrollmentId;
  private long version;

  @JdbcTypeCode(SqlTypes.JSON)
  private String payload;

  private UUID traceId;

  @Column(insertable = false, updatable = false)
  private String status;

  OutboxEvent(LessonCompleted event, UUID trace) {
    eventId = UUID.fromString(event.getEventId());
    enrollmentId = UUID.fromString(event.getEnrollmentId());
    version = event.getVersion();
    payload = event.toString();
    traceId = trace;
  }
}
