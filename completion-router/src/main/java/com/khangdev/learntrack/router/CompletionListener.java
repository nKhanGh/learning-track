package com.khangdev.learntrack.router;

import com.khangdev.events.*;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
class CompletionListener {
  private static final Logger log = LoggerFactory.getLogger(CompletionListener.class);
  private final EventCodec codec;
  private final KafkaTemplate<String, byte[]> kafka;
  private final AtomicBoolean abortOnce;

  CompletionListener(
      EventCodec codec,
      KafkaTemplate<String, byte[]> kafka,
      @Value("${lab.abort-once:false}") boolean abort) {
    this.codec = codec;
    this.kafka = kafka;
    this.abortOnce = new AtomicBoolean(abort);
  }

  @KafkaListener(
      topics = {Topics.PROGRESS, Topics.ROUTER_RECOVERY},
      groupId = "completion-router-v1")
  void route(ConsumerRecord<String, byte[]> input) {
    if (!kafka.inTransaction())
      throw new IllegalStateException("Router requires Kafka transaction");
    var lesson = codec.lesson(input.key(), input.value());
    CompletionMapper.map(lesson)
        .ifPresent(
            course -> {
              String trace =
                  EventCodec.header(input.headers(), "traceId", course.getSourceEventId());
              var record =
                  EventCodec.record(
                      Topics.COMPLETED,
                      input.key(),
                      codec.encode(course),
                      "CourseCompleted",
                      trace,
                      EventCodec.header(
                          input.headers(), "correlationId", course.getSourceEventId()));
              kafka.send(record).join();
              if (abortOnce.compareAndSet(true, false))
                throw new IllegalStateException("Lab abort after send");
              log.info(
                  "Routed traceId={} sourceEventId={} eventId={} partition={} offset={}",
                  trace,
                  lesson.getEventId(),
                  course.getEventId(),
                  input.partition(),
                  input.offset());
            });
  }
}
