package com.health.sus.fiap.producer.events;

import java.time.Instant;
import java.util.UUID;

/**
 * Envelope padrão para os eventos enviados ao Kafka.
 */
public record KafkaEvent<T>(
		UUID eventId,
		EventType type,
		Instant occurredAt,
		T payload
) {
	public static <T> KafkaEvent<T> now(EventType type, T payload) {
		return new KafkaEvent<>(UUID.randomUUID(), type, Instant.now(), payload);
	}
}
