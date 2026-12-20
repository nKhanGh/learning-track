package com.khangdev.events;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.khangdev.events.CourseEvents.CourseCompleted;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializer;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializer;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;

/** Always decode with the original subject, including retries and redrives. */
public final class EventCodec implements AutoCloseable {
  private final KafkaAvroSerializer lessonWriter = new KafkaAvroSerializer();
  private final KafkaAvroDeserializer lessonReader = new KafkaAvroDeserializer();
  private final KafkaProtobufSerializer<CourseCompleted> courseWriter =
      new KafkaProtobufSerializer<>();
  private final KafkaProtobufDeserializer<CourseCompleted> courseReader =
      new KafkaProtobufDeserializer<>();

  public EventCodec(String url) {
    this(url, false);
  }

  public EventCodec(String url, boolean register) {
    Map<String, Object> config =
        Map.of(
            "schema.registry.url",
            url,
            "value.subject.name.strategy",
            "io.confluent.kafka.serializers.subject.TopicNameStrategy",
            "auto.register.schemas",
            register,
            "specific.avro.reader",
            true,
            "specific.protobuf.value.type",
            CourseCompleted.class.getName());
    lessonWriter.configure(config, false);
    lessonReader.configure(config, false);
    courseWriter.configure(config, false);
    courseReader.configure(config, false);
  }

  public byte[] encode(LessonCompleted lesson) {
    return lessonWriter.serialize(Topics.PROGRESS, lesson);
  }

  public byte[] encode(CourseCompleted course) {
    return courseWriter.serialize(Topics.COMPLETED, course);
  }

  public LessonCompleted lesson(String key, byte[] value) {
    if (value == null) throw new IllegalArgumentException("Missing lesson");
    LessonCompleted event = (LessonCompleted) lessonReader.deserialize(Topics.PROGRESS, value);
    validate(
        key, event.getEnrollmentId(), event.getEventId(), event.getCourseId(), event.getVersion());
    UUID.fromString(event.getLessonId());
    Instant.parse(event.getOccurredAt());
    if (!"LessonCompleted".equals(event.getEventType())
        || event.getCompletedCount() < 1
        || event.getCompletedCount() > event.getTotalLessons())
      throw new IllegalArgumentException("Bad lesson");
    return event;
  }

  public CourseCompleted course(String key, byte[] value) {
    if (value == null) throw new IllegalArgumentException("Missing course");
    CourseCompleted event = courseReader.deserialize(Topics.COMPLETED, value);
    validate(
        key, event.getEnrollmentId(), event.getEventId(), event.getCourseId(), event.getVersion());
    UUID.fromString(event.getSourceEventId());
    Instant.parse(event.getCompletedAt());
    return event;
  }

  private static void validate(
      String key, String enrollment, String id, String course, long version) {
    if (!UUID.fromString(enrollment).toString().equals(key) || version < 1)
      throw new IllegalArgumentException("Invalid key or version");
    UUID.fromString(id);
    UUID.fromString(course);
  }

  public static ProducerRecord<String, byte[]> record(
      String topic, String key, byte[] value, String type, String trace, String correlation) {
    var record = new ProducerRecord<>(topic, key, value);
    record
        .headers()
        .add("eventType", type.getBytes(UTF_8))
        .add("traceId", trace.getBytes(UTF_8))
        .add("correlationId", correlation.getBytes(UTF_8));
    return record;
  }

  public static String header(Headers headers, String name, String fallback) {
    var h = headers.lastHeader(name);
    return h == null || h.value() == null ? fallback : new String(h.value(), UTF_8);
  }

  @Override
  public void close() {
    lessonReader.close();
    lessonWriter.close();
    courseReader.close();
    courseWriter.close();
  }
}
