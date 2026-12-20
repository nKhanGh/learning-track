package com.khangdev.learntrack.progress;

import com.khangdev.events.Topics;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.*;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.*;
import org.springframework.util.backoff.ExponentialBackOff;

@Configuration
class ProgressRetry {
  @Bean
  CommonErrorHandler progressErrors(KafkaTemplate<String, byte[]> kafka) {
    var recoverer =
        new DeadLetterPublishingRecoverer(
            kafka, (r, e) -> new TopicPartition(Topics.VIEW_DLT, r.partition()));
    recoverer.setFailIfSendResultIsError(true);
    var delays = new ExponentialBackOff(1000, 2);
    delays.setMaxAttempts(3);
    var errors = new DefaultErrorHandler(recoverer, delays);
    errors.addNotRetryableExceptions(
        IllegalArgumentException.class, java.time.format.DateTimeParseException.class);
    errors.setCommitRecovered(true);
    return errors;
  }
}
