package com.khangdev.learntrack.progress;

import com.khangdev.events.*;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
@Slf4j
@RequiredArgsConstructor
class ProgressListener {
  private final EventCodec codec;
  private final ProgressProjector projector;
  private final MeterRegistry metrics;

  @KafkaListener(topics = Topics.VIEW_RECOVERY, groupId = "progress-redrive-v1")
  @KafkaListener(topics = Topics.PROGRESS, groupId = "progress-view-v1")
  void consume(ConsumerRecord<String, byte[]> input, Acknowledgment ack) {
    var event = codec.lesson(input.key(), input.value());
    String outcome = projector.apply(event);
    // The transaction interceptor has committed before returning from the projector.
    ack.acknowledge();
    metrics.counter("progress.events", "outcome", outcome).increment();
    log.info(
        "traceId={} eventId={} version={} topic={} partition={} offset={} outcome={}",
        EventCodec.header(input.headers(), "traceId", "-"),
        event.getEventId(),
        event.getVersion(),
        input.topic(),
        input.partition(),
        input.offset(),
        outcome);
  }
}
