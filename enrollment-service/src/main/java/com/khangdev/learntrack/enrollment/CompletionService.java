package com.khangdev.learntrack.enrollment;

import com.khangdev.events.*;
import jakarta.persistence.EntityManager;
import java.time.Clock;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.KafkaException;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
@Slf4j
@RequiredArgsConstructor
class CompletionService {
  record Result(UUID eventId, long version, int completedCount, int totalLessons) {}

  record Change(Result value, boolean created) {}

  private final EnrollmentRepository enrollments;
  private final EntityManager entities;
  private final KafkaTemplate<String, byte[]> kafkaTemplate;
  private final EventCodec codec;
  private final Clock clock;

  @Transactional
  public Change complete(UUID id, UUID lesson, UUID trace) {
    var current =
        enrollments
            .lockForCompletion(id, lesson)
            .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    var key = new LessonCompletion.Id(id, lesson);
    var existing = entities.find(LessonCompletion.class, key);
    if (existing != null) return new Change(existing.snapshot(), false);

    var completion = current.complete(key);
    entities.persist(completion);
    // Catch DB constraint errors before sending. Flush does not commit PostgreSQL.
    entities.flush();
    var result = completion.snapshot();
    var event =
        new LessonCompleted(
            result.eventId().toString(),
            "LessonCompleted",
            clock.instant().toString(),
            id.toString(),
            current.getCourseId().toString(),
            lesson.toString(),
            result.version(),
            result.completedCount(),
            result.totalLessons());
    send(event, trace);
    return new Change(result, true);
  }

  private void send(LessonCompleted event, UUID trace) {
    try {
      var record =
          EventCodec.record(
              Topics.PROGRESS,
              event.getEnrollmentId(),
              codec.encode(event),
              event.getEventType(),
              trace.toString(),
              event.getEventId());
      var ack = kafkaTemplate.send(record).get(20, TimeUnit.SECONDS).getRecordMetadata();
      log.info(
          "ACK traceId={} eventId={} key={} topic={} partition={} offset={}",
          trace,
          event.getEventId(),
          record.key(),
          ack.topic(),
          ack.partition(),
          ack.offset());
    } catch (InterruptedException
        | ExecutionException
        | TimeoutException
        | KafkaException
        | org.springframework.kafka.KafkaException failure) {
      if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
      log.warn("Publish unconfirmed traceId={} eventId={}", trace, event.getEventId(), failure);
      throw new PublishFailure(trace, failure);
    }
  }

  static class PublishFailure extends RuntimeException {
    final UUID trace;

    PublishFailure(UUID trace, Throwable cause) {
      super(cause);
      this.trace = trace;
    }
  }
}
