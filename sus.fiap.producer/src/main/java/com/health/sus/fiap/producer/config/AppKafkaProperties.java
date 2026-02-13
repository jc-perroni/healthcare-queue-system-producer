package com.health.sus.fiap.producer.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Component
@ConfigurationProperties(prefix = "app.kafka")
public class AppKafkaProperties {
	/**
	 * Tópico único para eventos do sistema de fila.
	 */
	private String topicEvents = "healthcare.queue.events.v1";

	public String getTopicEvents() {
		return topicEvents;
	}

	public void setTopicEvents(String topicEvents) {
		this.topicEvents = topicEvents;
	}
}
