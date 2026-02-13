package com.health.sus.fiap.producer.sequence;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.dao.DataAccessException;

@Service
public class RedisSequenceService {
	private static final String KEY_SENHA_SEQ_PREFIX = "seq:senha:";
	private static final String KEY_SENHA_SEQ_FALLBACK = "seq:senha";

	private final StringRedisTemplate redis;

	public RedisSequenceService(StringRedisTemplate redis) {
		this.redis = redis;
	}

	public long nextSenhaNumero() {
		try {
			Long next = redis.opsForValue().increment(KEY_SENHA_SEQ_FALLBACK);
			if (next == null) {
				throw new SenhaSequenceUnavailableException("Não foi possível gerar a sequência de senha no Redis");
			}
			return next;
		} catch (DataAccessException e) {
			throw new SenhaSequenceUnavailableException("Redis indisponível para gerar a sequência de senha", e);
		}
	}

	public long nextSenhaNumero(String unidadeAtendimento) {
		String unidadeKey = normalizeUnidadeAtendimento(unidadeAtendimento);
		try {
			Long next = redis.opsForValue().increment(KEY_SENHA_SEQ_PREFIX + unidadeKey);
			if (next == null) {
				throw new SenhaSequenceUnavailableException("Não foi possível gerar a sequência de senha no Redis");
			}
			return next;
		} catch (DataAccessException e) {
			throw new SenhaSequenceUnavailableException("Redis indisponível para gerar a sequência de senha", e);
		}
	}

	private static String normalizeUnidadeAtendimento(String unidadeAtendimento) {
		if (unidadeAtendimento == null) {
			throw new IllegalArgumentException("unidadeAtendimento não pode ser nulo");
		}
		String trimmed = unidadeAtendimento.trim();
		if (trimmed.isEmpty()) {
			throw new IllegalArgumentException("unidadeAtendimento não pode ser vazio");
		}
		String normalized = trimmed.toUpperCase();
		String safe = normalized.replaceAll("[^A-Z0-9_-]", "_");
		return safe;
	}
}
