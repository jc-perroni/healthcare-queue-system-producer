package com.health.sus.fiap.producer.api;

import com.health.sus.fiap.producer.api.dto.AtendimentoFinalizadoRequest;
import com.health.sus.fiap.producer.api.dto.EventAcceptedResponse;
import com.health.sus.fiap.producer.api.dto.MedicoPontoRequest;
import com.health.sus.fiap.producer.api.dto.RetiradaSenhaRequest;
import com.health.sus.fiap.producer.api.dto.RetiradaSenhaAcceptedResponse;
import com.health.sus.fiap.producer.api.dto.SenhaExpiradaRequest;
import com.health.sus.fiap.producer.api.dto.SenhaPriorizadaRequest;
import com.health.sus.fiap.producer.config.AppKafkaProperties;
import com.health.sus.fiap.producer.events.EventPublisher;
import com.health.sus.fiap.producer.events.EventType;
import com.health.sus.fiap.producer.events.KafkaEvent;
import com.health.sus.fiap.producer.events.payload.AtendimentoFinalizadoPayload;
import com.health.sus.fiap.producer.events.payload.MedicoPontoPayload;
import com.health.sus.fiap.producer.events.payload.RetiradaSenhaPayload;
import com.health.sus.fiap.producer.events.payload.SenhaExpiradaPayload;
import com.health.sus.fiap.producer.events.payload.SenhaPriorizadaPayload;
import com.health.sus.fiap.producer.sequence.RedisSequenceService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.UUID;

@RestController
@RequestMapping("/api/events")
public class EventsController {
	private final EventPublisher publisher;
	private final AppKafkaProperties kafkaProperties;
	private final RedisSequenceService sequenceService;

	public EventsController(EventPublisher publisher, AppKafkaProperties kafkaProperties, RedisSequenceService sequenceService) {
		this.publisher = publisher;
		this.kafkaProperties = kafkaProperties;
		this.sequenceService = sequenceService;
	}

	@PostMapping("/medicos/entra-no-ponto")
	public ResponseEntity<EventAcceptedResponse> medicoEntraNoPonto(@Valid @RequestBody MedicoPontoRequest request) {
		Instant ts = request.timestamp() != null ? request.timestamp() : Instant.now();
		MedicoPontoPayload payload = new MedicoPontoPayload(request.codIdColaborador(), request.unidadeAtendimento(), ts);
		KafkaEvent<MedicoPontoPayload> event = new KafkaEvent<>(UUID.randomUUID(), EventType.MEDICO_ENTRA_NO_PONTO, ts, payload);
		String key = request.codIdColaborador();
		publisher.publish(key, event);
		return ResponseEntity.status(HttpStatus.ACCEPTED)
				.body(new EventAcceptedResponse(event.eventId(), event.type().name(), event.occurredAt(), kafkaProperties.getTopicEvents(), key));
	}

	@PostMapping("/medicos/sai-do-ponto")
	public ResponseEntity<EventAcceptedResponse> medicoSaiDoPonto(@Valid @RequestBody MedicoPontoRequest request) {
		Instant ts = request.timestamp() != null ? request.timestamp() : Instant.now();
		MedicoPontoPayload payload = new MedicoPontoPayload(request.codIdColaborador(), request.unidadeAtendimento(), ts);
		KafkaEvent<MedicoPontoPayload> event = new KafkaEvent<>(UUID.randomUUID(), EventType.MEDICO_SAI_DO_PONTO, ts, payload);
		String key = request.codIdColaborador();
		publisher.publish(key, event);
		return ResponseEntity.status(HttpStatus.ACCEPTED)
				.body(new EventAcceptedResponse(event.eventId(), event.type().name(), event.occurredAt(), kafkaProperties.getTopicEvents(), key));
	}

	@PostMapping("/senhas/retirada")
	public ResponseEntity<RetiradaSenhaAcceptedResponse> retiradaDeSenha(@Valid @RequestBody RetiradaSenhaRequest request) {
		Instant ts = request.timestamp() != null ? request.timestamp() : Instant.now();
		long senhaNumero = sequenceService.nextSenhaNumero(request.unidadeAtendimento());
		RetiradaSenhaPayload payload = new RetiradaSenhaPayload(senhaNumero, request.codCadastroSusPaciente(), request.unidadeAtendimento(), ts);
		KafkaEvent<RetiradaSenhaPayload> event = new KafkaEvent<>(UUID.randomUUID(), EventType.RETIRADA_DE_SENHA, ts, payload);
		String key = String.valueOf(request.codCadastroSusPaciente());
		publisher.publish(key, event);
		return ResponseEntity.status(HttpStatus.ACCEPTED)
				.body(new RetiradaSenhaAcceptedResponse(
					event.eventId(),
					event.type().name(),
					event.occurredAt(),
					kafkaProperties.getTopicEvents(),
					key,
					senhaNumero
				));
	}

	@PostMapping("/atendimentos/finalizado")
	public ResponseEntity<EventAcceptedResponse> atendimentoFinalizado(@Valid @RequestBody AtendimentoFinalizadoRequest request) {
		Instant ts = request.timestamp() != null ? request.timestamp() : Instant.now();
		AtendimentoFinalizadoPayload payload = new AtendimentoFinalizadoPayload(request.nrSeqAtendimento(), request.codIdColaborador(), request.unidadeAtendimento(), ts);
		KafkaEvent<AtendimentoFinalizadoPayload> event = new KafkaEvent<>(UUID.randomUUID(), EventType.ATENDIMENTO_FINALIZADO, ts, payload);
		String key = String.valueOf(request.nrSeqAtendimento());
		publisher.publish(key, event);
		return ResponseEntity.status(HttpStatus.ACCEPTED)
				.body(new EventAcceptedResponse(event.eventId(), event.type().name(), event.occurredAt(), kafkaProperties.getTopicEvents(), key));
	}

	@PostMapping("/senhas/expirada")
	public ResponseEntity<EventAcceptedResponse> senhaExpirada(@Valid @RequestBody SenhaExpiradaRequest request) {
		Instant ts = request.timestamp() != null ? request.timestamp() : Instant.now();
		SenhaExpiradaPayload payload = new SenhaExpiradaPayload(request.nrSeqAtendimento(), request.unidadeAtendimento(), ts);
		KafkaEvent<SenhaExpiradaPayload> event = new KafkaEvent<>(UUID.randomUUID(), EventType.SENHA_EXPIRADA, ts, payload);
		String key = String.valueOf(request.nrSeqAtendimento());
		publisher.publish(key, event);
		return ResponseEntity.status(HttpStatus.ACCEPTED)
				.body(new EventAcceptedResponse(event.eventId(), event.type().name(), event.occurredAt(), kafkaProperties.getTopicEvents(), key));
	}

	@PostMapping("/senhas/priorizada")
	public ResponseEntity<EventAcceptedResponse> senhaPriorizada(@Valid @RequestBody SenhaPriorizadaRequest request) {
		Instant ts = request.timestamp() != null ? request.timestamp() : Instant.now();
		SenhaPriorizadaPayload payload = new SenhaPriorizadaPayload(request.nrSeqAtendimento(), request.unidadeAtendimento(), request.motivo(), ts);
		KafkaEvent<SenhaPriorizadaPayload> event = new KafkaEvent<>(UUID.randomUUID(), EventType.SENHA_PRIORIZADA, ts, payload);
		String key = String.valueOf(request.nrSeqAtendimento());
		publisher.publish(key, event);
		return ResponseEntity.status(HttpStatus.ACCEPTED)
				.body(new EventAcceptedResponse(event.eventId(), event.type().name(), event.occurredAt(), kafkaProperties.getTopicEvents(), key));
	}


}
