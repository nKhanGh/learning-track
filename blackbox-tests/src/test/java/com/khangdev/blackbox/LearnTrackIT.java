package com.khangdev.blackbox;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.restassured.response.Response;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;
import org.junit.jupiter.api.*;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Only HTTP, using separate seeded enrollments in a fresh stack on each run. */
@Timeout(value = 90, unit = TimeUnit.SECONDS)
class LearnTrackIT {
  private static final JsonMapper JSON = JsonMapper.builder().build();
  private static final String WRITE = endpoint("enrollment");
  private static final String READ = endpoint("progress");
  private static final String BADGES = endpoint("badge");

  private static String endpoint(String service) {
    String value = System.getProperty(service + ".url", "");
    if (!value.matches("http://127[.]0[.]0[.]1:[0-9]+"))
      throw new IllegalArgumentException("Use scripts/blackbox.ps1 for isolated endpoints");
    return value + "/api/v1/enrollments/";
  }

  private static String enrollment(int n) {
    return "e0000000-0000-0000-0000-%012d".formatted(n);
  }

  private static String lesson(int n) {
    return "10000000-0000-0000-0000-%012d".formatted(n);
  }

  private Response put(String id, String lesson) {
    return given()
        .redirects()
        .follow(false)
        .when()
        .put(WRITE + id + "/lessons/" + lesson + "/completion");
  }

  private JsonNode body(Response response, int status) {
    response.then().log().ifValidationFails().statusCode(status);
    return JSON.readTree(response.asString());
  }

  private JsonNode complete(String id, int lesson, int expectedVersion) {
    Response response = put(id, lesson(lesson));
    JsonNode result = body(response, 201);
    UUID.fromString(response.header("X-Trace-Id"));
    UUID.fromString(result.required("eventId").asString());
    assertThat(result.required("version").intValue()).isEqualTo(expectedVersion);
    assertThat(result.required("completedCount").intValue()).isEqualTo(expectedVersion);
    assertThat(result.required("totalLessons").intValue()).isEqualTo(3);
    return result;
  }

  private JsonNode progress(String id) {
    return body(given().when().get(READ + id + "/progress"), 200);
  }

  private JsonNode badges(String id) {
    var result = body(given().when().get(BADGES + id + "/badges"), 200);
    assertThat(result.isArray()).isTrue();
    return result;
  }

  private void expectVersion(String id, int version, String status) {
    var view = progress(id);
    assertThat(view.required("appliedVersion").intValue()).isEqualTo(version);
    assertThat(view.required("completedCount").intValue()).isEqualTo(version);
    assertThat(view.required("totalLessons").intValue()).isEqualTo(3);
    assertThat(view.required("status").asString()).isEqualTo(status);
  }

  @Test
  void finalLessonEventuallyGrantsOneStableBadgeDespiteRetries() {
    String id = enrollment(1);
    expectVersion(id, 0, "NOT_STARTED");
    assertThat(badges(id).size()).isZero();
    var a = complete(id, 1, 1);
    var b = complete(id, 3, 2);
    assertThat(body(put(id, lesson(1)), 200)).isEqualTo(a);
    await()
        .alias("Two lessons visible before the final PUT")
        .atMost(Duration.ofSeconds(25))
        .untilAsserted(() -> expectVersion(id, 2, "IN_PROGRESS"));
    assertThat(badges(id).size()).isZero();
    var c = complete(id, 2, 3);
    assertThat(List.of(a.get("eventId"), b.get("eventId"), c.get("eventId")))
        .doesNotHaveDuplicates();
    await()
        .alias("Both independent projections have caught up")
        .pollInterval(Duration.ofMillis(250))
        .atMost(Duration.ofSeconds(45))
        .untilAsserted(
            () -> {
              expectVersion(id, 3, "COMPLETED");
              assertThat(badges(id).size()).isEqualTo(1);
            });
    var earned = badges(id);
    var badge = earned.get(0);
    assertThat(badge.required("badgeType").asString()).isEqualTo("COURSE_FINISHER");
    UUID.fromString(badge.required("eventId").asString());
    assertThat(badge.required("issuedAt").asString()).isNotBlank();
    assertThat(body(put(id, lesson(2)), 200)).isEqualTo(c);
    await()
        .during(Duration.ofSeconds(2))
        .atMost(Duration.ofSeconds(8))
        .untilAsserted(() -> assertThat(badges(id)).isEqualTo(earned));
  }

  @Test
  void concurrentIdenticalRequestsCreateExactlyOneCompletion() throws Exception {
    String id = enrollment(2);
    var start = new CyclicBarrier(2);
    Callable<Response> submit =
        () -> {
          start.await(10, TimeUnit.SECONDS);
          return put(id, lesson(1));
        };
    try (var pool = Executors.newFixedThreadPool(2)) {
      var left = pool.submit(submit);
      var right = pool.submit(submit);
      var a = left.get(20, TimeUnit.SECONDS);
      var b = right.get(20, TimeUnit.SECONDS);
      assertThat(List.of(a.statusCode(), b.statusCode())).containsExactlyInAnyOrder(200, 201);
      var first = JSON.readTree(a.asString());
      assertThat(first).isEqualTo(JSON.readTree(b.asString()));
      assertThat(first.required("version").intValue()).isEqualTo(1);
    }
    await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> expectVersion(id, 1, "IN_PROGRESS"));
    assertThat(badges(id).size()).isZero();
  }

  @Test
  void invalidPathAndUnknownLessonAreRejectedBeforeAnyCompletion() {
    var bad = body(put("not-a-uuid", lesson(1)), 400);
    assertThat(bad.required("code").asString()).isEqualTo("INVALID_ID");
    UUID.fromString(bad.required("traceId").asString());
    var id = enrollment(3);
    assertThat(body(put(id, lesson(99)), 404).required("code").asString()).isEqualTo("NOT_FOUND");
    complete(id, 1, 1);
  }

  @Test
  void unknownEnrollmentIsIsolatedAcrossAllThreeApis() {
    String unknown = UUID.randomUUID().toString();
    assertThat(body(put(unknown, lesson(1)), 404).required("code").asString())
        .isEqualTo("NOT_FOUND");
    var missing = body(given().get(READ + unknown + "/progress"), 404);
    assertThat(missing.required("code").asString()).isEqualTo("PROGRESS_NOT_FOUND");
    assertThat(badges(unknown).size()).isZero();
  }
}
