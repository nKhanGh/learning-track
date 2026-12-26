package com.khangdev.learntrack.badge;

import jakarta.persistence.*;
import java.time.OffsetDateTime;
import java.util.UUID;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

@Entity
@Table(name = "badge")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
class EarnedBadge {
  @Embeddable
  record Id(UUID enrollmentId, String badgeType) {}

  @EmbeddedId private Id id;
  private UUID eventId;
  private OffsetDateTime issuedAt;
}
