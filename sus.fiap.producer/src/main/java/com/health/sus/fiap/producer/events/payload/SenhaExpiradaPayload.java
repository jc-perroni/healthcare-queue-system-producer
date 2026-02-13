package com.health.sus.fiap.producer.events.payload;

import java.time.Instant;

public record SenhaExpiradaPayload(
		long nrSeqAtendimento,
		String unidadeAtendimento,
		Instant timestamp
) {
}
