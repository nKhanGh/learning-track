package com.khangdev.events;

import static org.assertj.core.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class EventValidationTest {
  @ParameterizedTest
  @CsvSource({
    "Wrong,1,1,3",
    "LessonCompleted,0,1,3",
    "LessonCompleted,1,0,3",
    "LessonCompleted,1,4,3"
  })
  void wireCompatibleButInvalidSnapshotsAreRejected(
      String type, long version, int count, int total) {
    String id = UUID.randomUUID().toString();
    var lesson =
        new LessonCompleted(id, type, "2026-01-01T00:00:00Z", id, id, id, version, count, total);
    try (var codec = new EventCodec("mock://validation", true)) {
      byte[] bytes = codec.encode(lesson);
      assertThatThrownBy(() -> codec.lesson(id, bytes))
          .isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  void businessTopicsRejectTombstones() {
    try (var codec = new EventCodec("mock://validation", true)) {
      assertThatThrownBy(() -> codec.lesson("k", null)).hasMessage("Missing lesson");
      assertThatThrownBy(() -> codec.course("k", null)).hasMessage("Missing course");
    }
  }

  @Test
  void repeatedHeaderUsesLastValueOrExplicitFallback() {
    var headers = new RecordHeaders();
    assertThat(EventCodec.header(headers, "traceId", "fallback")).isEqualTo("fallback");
    headers.add("traceId", new byte[] {1});
    headers.add("traceId", "lượt-2".getBytes(StandardCharsets.UTF_8));
    assertThat(EventCodec.header(headers, "traceId", "fallback")).isEqualTo("lượt-2");
    headers.add("traceId", null);
    assertThat(EventCodec.header(headers, "traceId", "fallback")).isEqualTo("fallback");
  }
}
