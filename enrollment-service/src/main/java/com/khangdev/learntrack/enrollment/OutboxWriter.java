package com.khangdev.learntrack.enrollment;

import com.khangdev.events.LessonCompleted;
import jakarta.persistence.EntityManager;
import java.util.UUID;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.*;

@Component
class OutboxWriter {
  private final EntityManager entities;

  OutboxWriter(EntityManager entities) {
    this.entities = entities;
  }

  @Transactional(propagation = Propagation.MANDATORY)
  public void record(LessonCompleted event, UUID trace) {
    entities.persist(new OutboxEvent(event, trace));
  }
}
