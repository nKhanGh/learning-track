package com.khangdev.learntrack.badge;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.khangdev.events.*;
import com.khangdev.events.CourseEvents.CourseCompleted;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class BadgeListenerTest {
  @Mock EventCodec codec;
  @Mock BadgeIssuer issuer;
  private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
  private final CourseCompleted event =
      CourseCompleted.newBuilder().setEventId("id").setEnrollmentId("E1").build();
  private final byte[] bytes = {1, 2};

  private ConsumerRecord<String, byte[]> record(String suffix) {
    return new ConsumerRecord<>(Topics.COMPLETED + suffix, 1, 9, "E1", bytes);
  }

  @Test
  void simulatedFailuresHappenBeforeIssuingAndTheSameBytesCanRecover() {
    when(codec.course("E1", bytes)).thenReturn(event);
    when(issuer.issue(event)).thenReturn("issued");
    var listener = new BadgeListener(codec, issuer, metrics, 2);
    assertThatThrownBy(() -> listener.consume(record("")))
        .isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(() -> listener.consume(record("-retry-1000")))
        .isInstanceOf(IllegalStateException.class);
    verifyNoInteractions(issuer);
    listener.consume(record("-retry-2000"));
    verify(issuer).issue(event);
    assertThat(metrics.get("badge.events").tag("outcome", "issued").counter().count()).isEqualTo(1);
  }

  @Test
  void invalidMessageDoesNotGrantABadge() {
    when(codec.course("E1", bytes)).thenThrow(new IllegalArgumentException("wrong enrollment"));
    var listener = new BadgeListener(codec, issuer, metrics, 0);
    assertThatThrownBy(() -> listener.consume(record(""))).hasMessage("wrong enrollment");
    verifyNoInteractions(issuer);
  }

  @Test
  void failedIssuanceIsNotCountedAsSuccess() {
    when(codec.course("E1", bytes)).thenReturn(event);
    when(issuer.issue(event)).thenThrow(new IllegalStateException("write failed"));
    var listener = new BadgeListener(codec, issuer, metrics, 0);
    assertThatThrownBy(() -> listener.consume(record(""))).hasMessage("write failed");
    assertThat(metrics.getMeters()).isEmpty();
  }
}
