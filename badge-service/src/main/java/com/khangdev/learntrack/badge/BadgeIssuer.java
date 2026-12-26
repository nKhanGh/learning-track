package com.khangdev.learntrack.badge;

import com.khangdev.events.CourseEvents.CourseCompleted;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
class BadgeIssuer {
  record Badge(String badgeType, UUID eventId, OffsetDateTime issuedAt) {}

  private final BadgeRepository badges;

  BadgeIssuer(BadgeRepository badges) {
    this.badges = badges;
  }

  @Transactional
  public String issue(CourseCompleted course) {
    var eventId = UUID.fromString(course.getEventId());
    if (badges.claim(eventId) == 0) return "duplicate";
    int rows = badges.issueIfAbsent(UUID.fromString(course.getEnrollmentId()), eventId);
    return rows == 1 ? "issued" : "already-earned";
  }

  List<Badge> find(UUID id) {
    return badges.findByIdEnrollmentId(id).stream()
        .map(row -> new Badge(row.id.badgeType(), row.eventId, row.issuedAt))
        .toList();
  }
}
