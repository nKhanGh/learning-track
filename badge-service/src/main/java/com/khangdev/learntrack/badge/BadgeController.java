package com.khangdev.learntrack.badge;

import java.util.List;
import java.util.UUID;
import org.springframework.web.bind.annotation.*;

@RestController
class BadgeController {
  private final BadgeIssuer issuer;

  BadgeController(BadgeIssuer issuer) {
    this.issuer = issuer;
  }

  @GetMapping("/api/v1/enrollments/{id}/badges")
  List<BadgeIssuer.Badge> get(@PathVariable UUID id) {
    return issuer.find(id);
  }
}
