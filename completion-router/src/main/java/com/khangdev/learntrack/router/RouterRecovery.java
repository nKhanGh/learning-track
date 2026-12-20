package com.khangdev.learntrack.router;

import com.khangdev.events.Topics;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.*;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.*;
import org.springframework.util.backoff.ExponentialBackOff;

@Configuration
class RouterRecovery {
  @Bean
  DefaultAfterRollbackProcessor<String, byte[]> routerAfterRollback(
      KafkaTemplate<String, byte[]> kafka) {
    var dlt =
        new DeadLetterPublishingRecoverer(
            kafka, (input, failure) -> new TopicPartition(Topics.ROUTER_DLT, input.partition()));
    dlt.setFailIfSendResultIsError(true);
    var delays = new ExponentialBackOff(1000, 2);
    delays.setMaxAttempts(3);
    var processor = new DefaultAfterRollbackProcessor<String, byte[]>(dlt, delays, kafka, true);
    processor.addNotRetryableExceptions(IllegalArgumentException.class);
    return processor;
  }
}
