package com.health.sus.fiap.producer.events.payload;

import java.time.Instant;

public record SenhaPriorizadaPayload(
		long nrSeqAtendimento,
		String unidadeAtendimento,
		String motivo,
		Instant timestamp
) {
}
