package com.khangdev.learntrack.router;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.khangdev.events.*;
import com.khangdev.events.CourseEvents.CourseCompleted;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

@ExtendWith(MockitoExtension.class)
class CompletionListenerTest {
  @Mock EventCodec codec;
  @Mock KafkaTemplate<String, byte[]> kafka;
  @Captor ArgumentCaptor<ProducerRecord<String, byte[]>> sent;
  @Captor ArgumentCaptor<CourseCompleted> mapped;
  private final ConsumerRecord<String, byte[]> in =
      new ConsumerRecord<>(Topics.PROGRESS, 0, 42, "E1", new byte[] {1});
  private final byte[] encoded = {5, 9};

  private void givenSnapshot(int count) {
    when(kafka.inTransaction()).thenReturn(true);
    var event =
        new LessonCompleted(
            "source",
            "LessonCompleted",
            "2026-01-01T00:00:00Z",
            "E1",
            "C1",
            "L2",
            (long) count,
            count,
            3);
    when(codec.lesson(in.key(), in.value())).thenReturn(event);
  }

  @Test
  void refusesToRouteOutsideATransaction() {
    var listener = new CompletionListener(codec, kafka, false);
    assertThatThrownBy(() -> listener.route(in)).hasMessageContaining("transaction");
    verifyNoInteractions(codec);
    verify(kafka, never()).send(sent.capture());
  }

  @Test
  void partialSnapshotProducesNothing() {
    givenSnapshot(2);
    new CompletionListener(codec, kafka, false).route(in);
    verify(codec, never()).encode(any(CourseCompleted.class));
    verify(kafka, never()).send(sent.capture());
  }

  @Test
  void completedCourseKeepsKeyTraceAndCausality() {
    givenSnapshot(3);
    in.headers()
        .add("traceId", "trace".getBytes(UTF_8))
        .add("correlationId", "corr".getBytes(UTF_8));
    when(codec.encode(any(CourseCompleted.class))).thenReturn(encoded);
    when(kafka.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, byte[]>>any()))
        .thenReturn(CompletableFuture.completedFuture(null));
    new CompletionListener(codec, kafka, false).route(in);
    verify(codec).encode(mapped.capture());
    assertThat(mapped.getValue().getSourceEventId()).isEqualTo("source");
    assertThat(mapped.getValue().getVersion()).isEqualTo(3);
    verify(kafka).send(sent.capture());
    var out = sent.getValue();
    assertThat(out.topic()).isEqualTo(Topics.COMPLETED);
    assertThat(out.key()).isEqualTo("E1");
    assertThat(out.value()).containsExactly(encoded);
    assertThat(EventCodec.header(out.headers(), "traceId", "")).isEqualTo("trace");
    assertThat(EventCodec.header(out.headers(), "correlationId", "")).isEqualTo("corr");
    assertThat(EventCodec.header(out.headers(), "eventType", "")).isEqualTo("CourseCompleted");
  }

  @Test
  void abortOnceThrowsAfterSendAndRedeliveryKeepsTheSameIdentity() {
    givenSnapshot(3);
    when(codec.encode(any(CourseCompleted.class))).thenReturn(encoded);
    when(kafka.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, byte[]>>any()))
        .thenReturn(CompletableFuture.completedFuture(null));
    var listener = new CompletionListener(codec, kafka, true);
    assertThatThrownBy(() -> listener.route(in)).hasMessage("Lab abort after send");
    verify(kafka).send(sent.capture());
    listener.route(in);
    verify(codec, times(2)).encode(mapped.capture());
    assertThat(mapped.getAllValues().getFirst()).isEqualTo(mapped.getAllValues().getLast());
    verify(kafka, times(2)).send(sent.capture());
    assertThat(EventCodec.header(sent.getValue().headers(), "traceId", "")).isEqualTo("source");
  }

  @Test
  void asyncBrokerFailurePropagatesToTransactionBoundary() {
    givenSnapshot(3);
    when(codec.encode(any(CourseCompleted.class))).thenReturn(encoded);
    var failure = new IllegalStateException("broker unavailable");
    when(kafka.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, byte[]>>any()))
        .thenReturn(CompletableFuture.failedFuture(failure));
    var listener = new CompletionListener(codec, kafka, false);
    assertThatThrownBy(() -> listener.route(in)).hasCause(failure);
  }
}
