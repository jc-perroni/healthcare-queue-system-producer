package com.health.sus.fiap.producer.api.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.time.Instant;

public record SenhaPriorizadaRequest(
		@NotNull Long nrSeqAtendimento,
		@NotBlank String unidadeAtendimento,
		String motivo,
		Instant timestamp
) {
}
