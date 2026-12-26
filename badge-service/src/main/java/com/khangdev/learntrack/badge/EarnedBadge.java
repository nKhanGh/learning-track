package com.khangdev.learntrack.badge;

import jakarta.persistence.*;
import java.time.OffsetDateTime;
import java.util.UUID;

@Entity
@Table(name = "badge")
class EarnedBadge {
  @Embeddable
  record Id(UUID enrollmentId, String badgeType) {}

  @EmbeddedId Id id;
  UUID eventId;
  OffsetDateTime issuedAt;

  protected EarnedBadge() {}
}
