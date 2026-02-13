package com.health.sus.fiap.producer.api.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.time.Instant;

public record AtendimentoFinalizadoRequest(
		@NotNull Long nrSeqAtendimento,
		@NotBlank String codIdColaborador,
		@NotBlank String unidadeAtendimento,
		Instant timestamp
) {
}
