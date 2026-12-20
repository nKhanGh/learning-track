package com.khangdev.learntrack.enrollment;

import java.util.UUID;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/v1/enrollments")
class CompletionController {
  private final CompletionService service;

  CompletionController(CompletionService service) {
    this.service = service;
  }

  @PutMapping("/{id}/lessons/{lessonId}/completion")
  ResponseEntity<CompletionService.Result> complete(
      @PathVariable UUID id, @PathVariable UUID lessonId) {
    UUID trace = UUID.randomUUID();
    var change = service.complete(id, lessonId, trace);
    return ResponseEntity.status(change.created() ? 201 : 200)
        .header("X-Trace-Id", trace.toString())
        .body(change.value());
  }

  @ExceptionHandler({ResponseStatusException.class, MethodArgumentTypeMismatchException.class})
  ProblemDetail error(Exception failure) {
    boolean invalid = failure instanceof MethodArgumentTypeMismatchException;
    ProblemDetail detail =
        ProblemDetail.forStatusAndDetail(
            invalid ? HttpStatus.BAD_REQUEST : HttpStatus.NOT_FOUND,
            invalid ? "Expected a UUID" : "Enrollment or lesson not found");
    detail.setProperty("code", invalid ? "INVALID_ID" : "NOT_FOUND");
    detail.setProperty("traceId", UUID.randomUUID());
    return detail;
  }
}
