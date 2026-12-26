package com.khangdev.learntrack.enrollment;

import com.khangdev.events.*;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.concurrent.TimeUnit;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.slf4j.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "app.outbox.enabled", havingValue = "true", matchIfMissing = true)
class OutboxRelay {
  private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

  private final OutboxRepository outbox;
  private final EventCodec codec;
  private final KafkaTemplate<String, byte[]> kafka;
  private final MeterRegistry metrics;

  OutboxRelay(
      OutboxRepository outbox,
      EventCodec codec,
      KafkaTemplate<String, byte[]> kafka,
      MeterRegistry metrics) {
    this.outbox = outbox;
    this.codec = codec;
    this.kafka = kafka;
    this.metrics = metrics;
    for (String state : java.util.List.of("PENDING", "FAILED")) {
      metrics.gauge(
          "outbox." + state.toLowerCase(java.util.Locale.ROOT),
          outbox,
          repository -> repository.countByStatus(state));
    }
  }

  // One scheduler for the entire deployment. Do not hold DB locks while waiting on the broker.
  @Scheduled(fixedDelayString = "${app.outbox.poll-delay:1s}")
  void publish() {
    for (var pending : outbox.findReady()) {
      try {
        send(pending);
        outbox.markPublished(pending.eventId);
        metrics.counter("outbox.published").increment();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      } catch (Exception failure) {
        outbox.markFailure(pending.eventId, failure.toString());
        metrics.counter("outbox.errors").increment();
        log.warn("Publish failed eventId={}", pending.eventId, failure);
      }
    }
  }

  private void send(OutboxEvent pending) throws Exception {
    var decoder =
        DecoderFactory.get().jsonDecoder(LessonCompleted.getClassSchema(), pending.payload);
    var event = new SpecificDatumReader<>(LessonCompleted.class).read(null, decoder);
    var record =
        EventCodec.record(
            Topics.PROGRESS,
            event.getEnrollmentId(),
            codec.encode(event),
            event.getEventType(),
            pending.traceId.toString(),
            event.getEventId());
    var metadata = kafka.send(record).get(190, TimeUnit.SECONDS).getRecordMetadata();
    log.info(
        "ACK traceId={} eventId={} key={} topic={} partition={} offset={}",
        pending.traceId,
        pending.eventId,
        record.key(),
        metadata.topic(),
        metadata.partition(),
        metadata.offset());
  }
}
