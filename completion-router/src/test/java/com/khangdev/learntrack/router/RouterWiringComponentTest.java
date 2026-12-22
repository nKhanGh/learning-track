package com.khangdev.learntrack.router;

import static org.assertj.core.api.Assertions.*;

import com.khangdev.events.Topics;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;
import org.springframework.kafka.listener.DefaultAfterRollbackProcessor;
import org.springframework.kafka.transaction.KafkaTransactionManager;

@Tag("component")
@SpringBootTest(
    properties = {
      "spring.kafka.listener.auto-startup=false",
      "spring.main.web-application-type=none"
    })
class RouterWiringComponentTest {
  @Test
  void listenerAndRecoveryUseTheTransactionalFactory(
      @Autowired KafkaListenerEndpointRegistry listeners,
      @Autowired KafkaTemplate<String, byte[]> template,
      @Autowired KafkaTransactionManager<String, byte[]> manager,
      @Autowired DefaultAfterRollbackProcessor<Object, Object> recovery) {
    assertThat(listeners.getListenerContainers()).hasSize(1);
    var container =
        (AbstractMessageListenerContainer<?, ?>)
            listeners.getListenerContainers().iterator().next();
    assertThat(container.isRunning()).isFalse();
    assertThat(container.getContainerProperties().getTopics())
        .containsExactlyInAnyOrder(Topics.PROGRESS, Topics.ROUTER_RECOVERY);
    assertThat(container.getContainerProperties().getKafkaAwareTransactionManager())
        .isSameAs(manager);
    assertThat(manager.getProducerFactory()).isSameAs(template.getProducerFactory());
    assertThat(template.isTransactional()).isTrue();
    assertThat(container.getAfterRollbackProcessor()).isSameAs(recovery);
    assertThat(recovery.isProcessInTransaction()).isTrue();
  }
}
