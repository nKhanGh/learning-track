package com.khangdev.learntrack.progress;

import com.khangdev.events.LessonCompleted;
import java.util.Optional;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
class ProgressProjector {
  record View(int completedCount, int totalLessons, long appliedVersion, String status) {}

  private final ProgressRepository progress;

  Optional<View> get(UUID id) {
    return progress
        .findById(id)
        .map(
            row ->
                new View(
                    row.getCompletedCount(),
                    row.getTotalLessons(),
                    row.getAppliedVersion(),
                    row.status()));
  }

  @Transactional
  public String apply(LessonCompleted event) {
    if (progress.claim(UUID.fromString(event.getEventId())) == 0) return "duplicate";
    int updated =
        progress.applyIfNewer(
            UUID.fromString(event.getEnrollmentId()),
            event.getCompletedCount(),
            event.getTotalLessons(),
            event.getVersion());
    return updated == 0 ? "stale" : "applied";
  }
}
