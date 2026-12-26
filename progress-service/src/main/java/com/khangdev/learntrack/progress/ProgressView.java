package com.khangdev.learntrack.progress;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import java.util.UUID;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

@Entity
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
class ProgressView {
  @Id private UUID enrollmentId;
  private int completedCount;
  private int totalLessons;
  private long appliedVersion;

  String status() {
    if (completedCount == totalLessons) return "COMPLETED";
    return completedCount == 0 ? "NOT_STARTED" : "IN_PROGRESS";
  }
}
