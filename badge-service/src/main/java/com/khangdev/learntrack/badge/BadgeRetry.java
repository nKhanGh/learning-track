package com.khangdev.learntrack.badge;

import org.springframework.context.annotation.*;
import org.springframework.kafka.retrytopic.RetryTopicConfigurationSupport;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

@Configuration
class BadgeRetry extends RetryTopicConfigurationSupport {
  @Bean
  ThreadPoolTaskScheduler taskScheduler() {
    var scheduler = new ThreadPoolTaskScheduler();
    scheduler.setThreadNamePrefix("badge-backoff-");
    return scheduler;
  }

  @Override
  protected void configureCustomizers(CustomizersConfigurer customizers) {
    customizers.customizeDeadLetterPublishingRecoverer(
        recoverer -> recoverer.setFailIfSendResultIsError(true));
  }
}
