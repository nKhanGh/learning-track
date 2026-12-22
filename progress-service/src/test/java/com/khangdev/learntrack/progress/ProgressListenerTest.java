package com.khangdev.learntrack.progress;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.khangdev.events.*;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.kafka.support.Acknowledgment;

@ExtendWith(MockitoExtension.class)
class ProgressListenerTest {
  @Mock EventCodec codec;
  @Mock ProgressProjector projector;
  @Mock Acknowledgment ack;
  private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
  private final ConsumerRecord<String, byte[]> input =
      new ConsumerRecord<>(Topics.PROGRESS, 2, 7, "E1", new byte[] {1});
  private final LessonCompleted event =
      new LessonCompleted("event", "LessonCompleted", "now", "E1", "C", "L", 2L, 2, 3);

  @ParameterizedTest
  @ValueSource(strings = {"applied", "duplicate", "stale"})
  void successfulOutcomeAcknowledgesOnlyAfterApplying(String outcome) {
    when(codec.lesson(input.key(), input.value())).thenReturn(event);
    when(projector.apply(event)).thenReturn(outcome);
    new ProgressListener(codec, projector, metrics).consume(input, ack);
    var order = inOrder(projector, ack);
    order.verify(projector).apply(event);
    order.verify(ack).acknowledge();
    verifyNoMoreInteractions(ack);
    assertThat(metrics.get("progress.events").tag("outcome", outcome).counter().count())
        .isEqualTo(1);
  }

  @Test
  void failedTransactionPropagatesWithoutAdvancingOffset() {
    when(codec.lesson(input.key(), input.value())).thenReturn(event);
    var failure = new DataAccessResourceFailureException("DB unavailable");
    when(projector.apply(event)).thenThrow(failure);
    var listener = new ProgressListener(codec, projector, metrics);
    assertThatThrownBy(() -> listener.consume(input, ack)).isSameAs(failure);
    verifyNoInteractions(ack);
    assertThat(metrics.getMeters()).isEmpty();
  }

  @Test
  void invalidPayloadNeverReachesDatabase() {
    when(codec.lesson(input.key(), input.value()))
        .thenThrow(new IllegalArgumentException("bad record"));
    var listener = new ProgressListener(codec, projector, metrics);
    assertThatThrownBy(() -> listener.consume(input, ack)).hasMessage("bad record");
    verifyNoInteractions(projector, ack);
  }
}
