package com.health.sus.fiap.producer.api.dto;

import java.time.Instant;
import java.util.UUID;

public record RetiradaSenhaAcceptedResponse(
		UUID eventId,
		String type,
		Instant occurredAt,
		String topic,
		String key,
		long nrSenhaAtendimento
) {
}
