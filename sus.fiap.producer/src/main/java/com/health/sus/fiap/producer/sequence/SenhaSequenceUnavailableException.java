package com.health.sus.fiap.producer.sequence;

/**
 * Indica indisponibilidade temporária do Redis ao gerar a sequência de senha.
 */
public class SenhaSequenceUnavailableException extends RuntimeException {
	public SenhaSequenceUnavailableException(String message) {
		super(message);
	}

	public SenhaSequenceUnavailableException(String message, Throwable cause) {
		super(message, cause);
	}
}
