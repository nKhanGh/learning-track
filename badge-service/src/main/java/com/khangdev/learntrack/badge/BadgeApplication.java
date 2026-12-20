package com.khangdev.learntrack.badge;

import com.khangdev.events.EventCodec;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.EnableKafka;

@SpringBootApplication
@EnableKafka
public class BadgeApplication {
  public static void main(String[] args) {
    SpringApplication.run(BadgeApplication.class, args);
  }

  @Bean
  EventCodec eventCodec(@Value("${app.registry}") String registry) {
    return new EventCodec(registry);
  }
}
