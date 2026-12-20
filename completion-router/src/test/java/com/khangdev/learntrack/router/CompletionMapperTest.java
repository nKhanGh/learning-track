package com.khangdev.learntrack.router;

import static org.assertj.core.api.Assertions.assertThat;

import com.khangdev.events.LessonCompleted;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class CompletionMapperTest {
  @Test
  void onlyFinalSnapshotEmitsStableEvent() {
    String id = UUID.randomUUID().toString();
    var event =
        new LessonCompleted(id, "LessonCompleted", "2026-02-01T00:00:00Z", id, id, id, 2L, 2, 3);
    assertThat(CompletionMapper.map(event)).isEmpty();
    event.setCompletedCount(3);
    event.setVersion(3L);
    var result = CompletionMapper.map(event).orElseThrow();
    assertThat(result.getSourceEventId()).isEqualTo(id);
    assertThat(result.getEventId()).isNotEqualTo(id);
    assertThat(CompletionMapper.map(event)).contains(result);
  }
}
