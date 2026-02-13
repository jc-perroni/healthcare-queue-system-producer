package com.health.sus.fiap.producer.events.payload;

import java.time.Instant;

public record MedicoPontoPayload(
		String codIdColaborador,
		String unidadeAtendimento,
		Instant timestamp
) {
}
