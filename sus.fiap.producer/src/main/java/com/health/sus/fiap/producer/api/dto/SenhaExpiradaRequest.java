package com.health.sus.fiap.producer.api.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.time.Instant;

public record SenhaExpiradaRequest(
		@NotNull Long nrSeqAtendimento,
		@NotBlank String unidadeAtendimento,
		Instant timestamp
) {
}
