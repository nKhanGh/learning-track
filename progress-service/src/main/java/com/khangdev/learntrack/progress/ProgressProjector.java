package com.khangdev.learntrack.progress;

import com.khangdev.events.LessonCompleted;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
class ProgressProjector {
  record View(int completedCount, int totalLessons, long appliedVersion, String status) {}

  private final ProgressRepository progress;

  ProgressProjector(ProgressRepository progress) {
    this.progress = progress;
  }

  Optional<View> get(UUID id) {
    return progress
        .findById(id)
        .map(
            row ->
                new View(row.completedCount, row.totalLessons, row.appliedVersion, row.status()));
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
