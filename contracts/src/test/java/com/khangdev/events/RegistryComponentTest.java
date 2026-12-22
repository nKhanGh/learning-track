package com.khangdev.events;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.assertj.core.api.Assertions.*;

import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import java.nio.ByteBuffer;
import java.util.UUID;
import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

@Tag("component")
class RegistryComponentTest {
  @RegisterExtension
  final WireMockExtension registry =
      WireMockExtension.newInstance()
          .options(options().dynamicPort().bindAddress("127.0.0.1"))
          .build();

  private static final String LOOKUP = "/subjects/learning.progress.v1-value/?";

  private LessonCompleted fixture() {
    var id = UUID.randomUUID().toString();
    return new LessonCompleted(id, "LessonCompleted", "2026-01-01T00:00:00Z", id, id, id, 1L, 1, 3);
  }

  @Test
  void usesExistingSchemaIdInWirePrefixAndCachesIt() {
    registry.stubFor(
        post(urlPathMatching(LOOKUP))
            .withRequestBody(matchingJsonPath("$.schema", containing("LessonCompleted")))
            .willReturn(
                okJson("{\"id\":731,\"version\":1,\"subject\":\"learning.progress.v1-value\"}")));
    try (var codec = new EventCodec(registry.baseUrl())) {
      for (int i = 0; i < 2; i++) {
        var payload = ByteBuffer.wrap(codec.encode(fixture()));
        assertThat(payload.get()).as("Confluent magic byte").isZero();
        assertThat(payload.getInt()).as("schema id, network byte order").isEqualTo(731);
        assertThat(payload.hasRemaining()).isTrue();
      }
    }
    registry.verify(1, postRequestedFor(urlPathMatching(LOOKUP)));
    registry.verify(0, postRequestedFor(urlPathMatching(".*/versions/?")));
  }

  @Test
  void missingSchemaFailsClosedWithoutRegisteringAnUnreviewedContract() {
    registry.stubFor(
        post(urlPathMatching(LOOKUP))
            .willReturn(
                aResponse()
                    .withStatus(404)
                    .withHeader("Content-Type", "application/json")
                    .withBody("{\"error_code\":40403,\"message\":\"Schema not found\"}")));
    try (var codec = new EventCodec(registry.baseUrl())) {
      assertThatThrownBy(() -> codec.encode(fixture()))
          .isInstanceOf(SerializationException.class)
          .hasStackTraceContaining("40403");
    }
    registry.verify(0, postRequestedFor(urlPathMatching(".*/versions/?")));
  }
}
