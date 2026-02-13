package com.health.sus.fiap.producer.events.payload;

import java.time.Instant;

public record RetiradaSenhaPayload(
		long nrSenhaAtendimento,
		long codCadastroSusPaciente,
		String unidadeAtendimento,
		Instant timestamp
) {
}
