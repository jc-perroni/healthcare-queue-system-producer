package com.health.sus.fiap.producer.api.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.time.Instant;

public record RetiradaSenhaRequest(
		@NotNull Long codCadastroSusPaciente,
		@NotBlank String unidadeAtendimento,
		Instant timestamp
) {
}
