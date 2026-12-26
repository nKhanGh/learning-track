package com.khangdev.learntrack.badge;

import java.util.List;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

@RestController
@RequiredArgsConstructor
class BadgeController {
  private final BadgeIssuer issuer;

  @GetMapping("/api/v1/enrollments/{id}/badges")
  List<BadgeIssuer.Badge> get(@PathVariable UUID id) {
    return issuer.find(id);
  }
}
