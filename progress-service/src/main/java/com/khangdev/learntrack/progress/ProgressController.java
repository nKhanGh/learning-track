package com.khangdev.learntrack.progress;

import java.util.UUID;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;

@RestController
class ProgressController {
  private final ProgressProjector projector;

  ProgressController(ProgressProjector projector) {
    this.projector = projector;
  }

  @GetMapping("/api/v1/enrollments/{id}/progress")
  ResponseEntity<?> get(@PathVariable UUID id) {
    var current = projector.get(id);
    if (current.isPresent()) return ResponseEntity.ok(current.get());
    var problem = ProblemDetail.forStatus(HttpStatus.NOT_FOUND);
    problem.setProperty("code", "PROGRESS_NOT_FOUND");
    problem.setProperty("traceId", UUID.randomUUID());
    return ResponseEntity.of(problem).build();
  }
}
