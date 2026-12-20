package com.khangdev.learntrack.enrollment;

import com.khangdev.events.EventCodec;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class EnrollmentApplication {
  public static void main(String[] args) {
    SpringApplication.run(EnrollmentApplication.class, args);
  }

  @Bean
  java.time.Clock clock() {
    return java.time.Clock.systemUTC();
  }

  @Bean
  EventCodec eventCodec(@Value("${app.registry}") String registry) {
    return new EventCodec(registry);
  }
}
