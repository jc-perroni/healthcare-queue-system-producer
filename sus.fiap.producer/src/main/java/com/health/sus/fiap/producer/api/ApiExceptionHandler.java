package com.health.sus.fiap.producer.api;

import com.health.sus.fiap.producer.sequence.SenhaSequenceUnavailableException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class ApiExceptionHandler {
	@ExceptionHandler(SenhaSequenceUnavailableException.class)
	public ResponseEntity<ProblemDetail> handleSenhaSequenceUnavailable(SenhaSequenceUnavailableException ex) {
		ProblemDetail pd = ProblemDetail.forStatus(HttpStatus.SERVICE_UNAVAILABLE);
		pd.setTitle("Serviço temporariamente indisponível");
		pd.setDetail("Não foi possível gerar a senha agora. Tente novamente em breve.");

		HttpHeaders headers = new HttpHeaders();
		headers.add(HttpHeaders.RETRY_AFTER, "5");
		return new ResponseEntity<>(pd, headers, HttpStatus.SERVICE_UNAVAILABLE);
	}
}
