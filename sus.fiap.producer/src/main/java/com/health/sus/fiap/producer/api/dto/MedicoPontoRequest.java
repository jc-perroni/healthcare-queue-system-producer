package com.health.sus.fiap.producer.api.dto;

import jakarta.validation.constraints.NotBlank;

import java.time.Instant;

public record MedicoPontoRequest(
		@NotBlank String codIdColaborador,
		@NotBlank String unidadeAtendimento,
		Instant timestamp
) {
}
