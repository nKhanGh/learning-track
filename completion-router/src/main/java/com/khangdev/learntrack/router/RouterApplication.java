package com.khangdev.learntrack.router;

import com.khangdev.events.EventCodec;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class RouterApplication {
  public static void main(String[] args) {
    SpringApplication.run(RouterApplication.class, args);
  }

  @Bean
  EventCodec eventCodec(@Value("${app.registry}") String registry) {
    return new EventCodec(registry);
  }
}
