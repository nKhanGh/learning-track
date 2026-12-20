package com.khangdev.learntrack.badge;

import com.khangdev.events.*;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.*;
import org.springframework.stereotype.Component;

@Component
class BadgeListener {
  private static final Logger log = LoggerFactory.getLogger(BadgeListener.class);
  private final EventCodec codec;
  private final BadgeIssuer issuer;
  private final MeterRegistry metrics;
  private final AtomicInteger failures;

  BadgeListener(
      EventCodec codec,
      BadgeIssuer issuer,
      MeterRegistry metrics,
      @Value("${lab.badge-failures:0}") int failures) {
    this.codec = codec;
    this.issuer = issuer;
    this.metrics = metrics;
    this.failures = new AtomicInteger(failures);
  }

  @RetryableTopic(
      attempts = "4",
      backOff = @BackOff(delay = 1000, multiplier = 2, maxDelay = 4000),
      autoCreateTopics = "false",
      autoStartDltHandler = "false",
      exclude = {IllegalArgumentException.class, java.time.format.DateTimeParseException.class})
  @KafkaListener(topics = Topics.COMPLETED, groupId = "badge-v1")
  void consume(ConsumerRecord<String, byte[]> input) {
    var event = codec.course(input.key(), input.value());
    if (failures.getAndUpdate(i -> Math.max(0, i - 1)) > 0) {
      log.warn("Lab failure eventId={} topic={}", event.getEventId(), input.topic());
      throw new IllegalStateException("Simulated temporary issue");
    }
    String outcome = issuer.issue(event);
    metrics.counter("badge.events", "outcome", outcome).increment();
    log.info(
        "traceId={} eventId={} topic={} partition={} offset={} outcome={}",
        EventCodec.header(input.headers(), "traceId", "-"),
        event.getEventId(),
        input.topic(),
        input.partition(),
        input.offset(),
        outcome);
  }
}
