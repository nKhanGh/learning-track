package com.khangdev.events;

import static org.assertj.core.api.Assertions.*;

import com.khangdev.events.CourseEvents.CourseCompleted;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class EventCodecTest {
  @Test
  void bothWireFormatsAndKeyValidation() {
    io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry.getClientForScope(
        "wire",
        java.util.List.of(
            new io.confluent.kafka.schemaregistry.avro.AvroSchemaProvider(),
            new io.confluent.kafka.schemaregistry.protobuf.ProtobufSchemaProvider()));
    var id = UUID.randomUUID().toString();
    String when = "2026-01-01T00:00:00Z";
    try (var codec = new EventCodec("mock://wire", true)) {
      var lesson = new LessonCompleted(id, "LessonCompleted", when, id, id, id, 1L, 1, 3);
      var course =
          CourseCompleted.newBuilder()
              .setEventId(id)
              .setSourceEventId(id)
              .setEnrollmentId(id)
              .setCourseId(id)
              .setCompletedAt(when)
              .setVersion(3)
              .build();
      byte[] raw = codec.encode(lesson);
      assertThat(codec.lesson(id, raw)).isEqualTo(lesson);
      assertThatThrownBy(() -> codec.lesson("wrong", raw))
          .isInstanceOf(IllegalArgumentException.class);
      assertThat(codec.course(id, codec.encode(course))).isEqualTo(course);
    }
  }
}
