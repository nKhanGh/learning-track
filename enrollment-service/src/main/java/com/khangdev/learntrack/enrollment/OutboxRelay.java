package com.khangdev.learntrack.enrollment;

import com.khangdev.events.*;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.slf4j.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "app.outbox.enabled", havingValue = "true", matchIfMissing = true)
class OutboxRelay {
  private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

  record Pending(UUID eventId, UUID enrollmentId, String payload, UUID traceId) {}

  private final JdbcClient db;
  private final EventCodec codec;
  private final KafkaTemplate<String, byte[]> kafka;
  private final MeterRegistry metrics;

  OutboxRelay(
      JdbcClient db, EventCodec codec, KafkaTemplate<String, byte[]> kafka, MeterRegistry metrics) {
    this.db = db;
    this.codec = codec;
    this.kafka = kafka;
    this.metrics = metrics;
    for (String state : java.util.List.of("PENDING", "FAILED")) {
      metrics.gauge(
          "outbox." + state.toLowerCase(java.util.Locale.ROOT),
          db,
          client ->
              client
                  .sql("SELECT count(*) FROM outbox_event WHERE status=?")
                  .param(state)
                  .query(Long.class)
                  .single());
    }
  }

  // One scheduler for the entire deployment. Do not hold DB locks while waiting on the broker.
  @Scheduled(fixedDelayString = "${app.outbox.poll-delay:1s}")
  void publish() {
    var batch =
        db.sql(
                """
    SELECT event_id,enrollment_id,payload::text AS payload,trace_id FROM outbox_event o
    WHERE status='PENDING' AND next_attempt_at<=now()
      AND NOT EXISTS (SELECT 1 FROM outbox_event earlier
       WHERE earlier.enrollment_id=o.enrollment_id AND earlier.version<o.version
         AND earlier.status<>'PUBLISHED')
    ORDER BY next_attempt_at, event_id LIMIT 50
    """)
            .query(Pending.class)
            .list();
    for (Pending pending : batch) {
      try {
        send(pending);
        db.sql("UPDATE outbox_event SET status='PUBLISHED',last_error=NULL WHERE event_id=?")
            .param(pending.eventId())
            .update();
        metrics.counter("outbox.published").increment();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      } catch (Exception failure) {
        db.sql(
                """
        UPDATE outbox_event SET attempts=attempts+1,last_error=?,
          status=CASE WHEN attempts>=9 THEN 'FAILED' ELSE 'PENDING' END,
          next_attempt_at=now()+least(60,power(2,attempts))*interval '1 second' WHERE event_id=?
        """)
            .params(failure.toString(), pending.eventId())
            .update();
        metrics.counter("outbox.errors").increment();
        log.warn("Publish failed eventId={}", pending.eventId(), failure);
      }
    }
  }

  private void send(Pending pending) throws Exception {
    var decoder =
        DecoderFactory.get().jsonDecoder(LessonCompleted.getClassSchema(), pending.payload());
    var event = new SpecificDatumReader<>(LessonCompleted.class).read(null, decoder);
    var record =
        EventCodec.record(
            Topics.PROGRESS,
            event.getEnrollmentId(),
            codec.encode(event),
            event.getEventType(),
            pending.traceId().toString(),
            event.getEventId());
    var metadata = kafka.send(record).get(190, TimeUnit.SECONDS).getRecordMetadata();
    log.info(
        "ACK traceId={} eventId={} key={} topic={} partition={} offset={}",
        pending.traceId(),
        pending.eventId(),
        record.key(),
        metadata.topic(),
        metadata.partition(),
        metadata.offset());
  }
}
