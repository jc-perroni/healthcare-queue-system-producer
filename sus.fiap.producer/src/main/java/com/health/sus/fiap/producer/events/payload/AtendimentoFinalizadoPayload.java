package com.health.sus.fiap.producer.events.payload;

import java.time.Instant;

public record AtendimentoFinalizadoPayload(
		long nrSeqAtendimento,
		String codIdColaborador,
		String unidadeAtendimento,
		Instant timestamp
) {
}
