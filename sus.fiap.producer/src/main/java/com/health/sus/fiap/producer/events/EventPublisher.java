package com.health.sus.fiap.producer.events;

import com.health.sus.fiap.producer.config.AppKafkaProperties;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.concurrent.TimeUnit;

@Service
public class EventPublisher {
	private final KafkaTemplate<String, Object> kafkaTemplate;
	private final AppKafkaProperties kafkaProperties;

	public EventPublisher(KafkaTemplate<String, Object> kafkaTemplate, AppKafkaProperties kafkaProperties) {
		this.kafkaTemplate = kafkaTemplate;
		this.kafkaProperties = kafkaProperties;
	}

	public void publish(String key, KafkaEvent<?> event) {
		try {
			kafkaTemplate
					.send(kafkaProperties.getTopicEvents(), key, event)
					.get(30, TimeUnit.SECONDS);
		} catch (Exception e) {
			throw new IllegalStateException("Falha ao publicar evento no Kafka. type=" + event.type() + ", topic=" + kafkaProperties.getTopicEvents(), e);
		}
	}
}
