package com.khangdev.learntrack.progress;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import java.util.UUID;

@Entity
class ProgressView {
  @Id UUID enrollmentId;
  int completedCount;
  int totalLessons;
  long appliedVersion;

  protected ProgressView() {}

  String status() {
    if (completedCount == totalLessons) return "COMPLETED";
    return completedCount == 0 ? "NOT_STARTED" : "IN_PROGRESS";
  }
}
