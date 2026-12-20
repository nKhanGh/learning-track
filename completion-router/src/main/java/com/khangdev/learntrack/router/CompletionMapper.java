package com.khangdev.learntrack.router;

import com.khangdev.events.*;
import com.khangdev.events.CourseEvents.CourseCompleted;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.UUID;

final class CompletionMapper {
  private CompletionMapper() {}

  static Optional<CourseCompleted> map(LessonCompleted input) {
    if (input.getCompletedCount() != input.getTotalLessons()) return Optional.empty();
    var eventId =
        UUID.nameUUIDFromBytes(
            ("CourseCompleted:" + input.getEventId()).getBytes(StandardCharsets.UTF_8));
    return Optional.of(
        CourseCompleted.newBuilder()
            .setEventId(eventId.toString())
            .setSourceEventId(input.getEventId())
            .setEnrollmentId(input.getEnrollmentId())
            .setCourseId(input.getCourseId())
            .setVersion(input.getVersion())
            .setCompletedAt(input.getOccurredAt())
            .build());
  }
}
