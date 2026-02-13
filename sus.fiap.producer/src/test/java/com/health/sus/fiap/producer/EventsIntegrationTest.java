package com.health.sus.fiap.producer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class EventsIntegrationTest {
	private static final String TOPIC = "healthcare.queue.events.it." + UUID.randomUUID();
	private static final ObjectMapper MAPPER = new ObjectMapper().registerModule(new JavaTimeModule());
	private static final HttpClient HTTP = HttpClient.newHttpClient();

	@Container
	@SuppressWarnings("resource")
	static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:3.8.0"));

	@Container
	@SuppressWarnings("resource")
	static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
			.withExposedPorts(6379);

	@DynamicPropertySource
	static void overrideProps(DynamicPropertyRegistry registry) {
		registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
		registry.add("app.kafka.topic-events", () -> TOPIC);
		registry.add("spring.data.redis.host", REDIS::getHost);
		registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
		registry.add("server.error.include-message", () -> "always");
		registry.add("server.error.include-exception", () -> "true");
		registry.add("server.error.include-stacktrace", () -> "always");
	}

	@LocalServerPort
	int port;

	Consumer<String, String> consumer;
	TopicPartition topicPartition;
	long startOffset;

	@BeforeAll
	static void beforeAll() throws Exception {
		createTopicIfNeeded();
	}

	@BeforeEach
	void beforeEach() throws Exception {
		REDIS.execInContainer("redis-cli", "FLUSHALL");
		consumer = createConsumer();
		topicPartition = new TopicPartition(TOPIC, 0);
		consumer.assign(List.of(topicPartition));
		consumer.poll(Duration.ofMillis(50));
		startOffset = consumer.endOffsets(List.of(topicPartition)).get(topicPartition);
		consumer.seek(topicPartition, startOffset);
	}

	@AfterEach
	void afterEach() {
		if (consumer != null) {
			consumer.close();
		}
	}

	@Test
	void shouldPublishMessagesToKafkaForAllEndpoints() throws Exception {
		String baseUrl = "http://localhost:" + port + "/api/events";
		long startEndOffset = startOffset;

		JsonNode medicoResp = MAPPER.readTree(postJson(baseUrl + "/medicos/entra-no-ponto", "{\n" +
				"  \"codIdColaborador\": \"123\",\n" +
				"  \"unidadeAtendimento\": \"UPA1\",\n" +
				"  \"timestamp\": \"2026-02-13T12:10:00Z\"\n" +
				"}"));
		assertEquals("MEDICO_ENTRA_NO_PONTO", medicoResp.path("type").asText());
		assertEquals(TOPIC, medicoResp.path("topic").asText());
		awaitEndOffsetAtLeast(startEndOffset + 1);

		String retirada = postJson(baseUrl + "/senhas/retirada", "{\n" +
				"  \"codCadastroSusPaciente\": 1,\n" +
				"  \"unidadeAtendimento\": \"UPA2\",\n" +
				"  \"timestamp\": \"2026-02-13T12:30:00Z\"\n" +
				"}");
		JsonNode retiradaBody = MAPPER.readTree(retirada);
		long nrSenhaUPA2_1 = retiradaBody.get("nrSenhaAtendimento").asLong();
		assertEquals("RETIRADA_DE_SENHA", retiradaBody.path("type").asText());
		assertEquals(TOPIC, retiradaBody.path("topic").asText());
		assertEquals(1L, nrSenhaUPA2_1);
		awaitEndOffsetAtLeast(startEndOffset + 2);

		JsonNode finalizadoResp = MAPPER.readTree(postJson(baseUrl + "/atendimentos/finalizado", "{\n" +
				"  \"nrSeqAtendimento\": 100,\n" +
				"  \"codIdColaborador\": \"123\",\n" +
				"  \"unidadeAtendimento\": \"UPA1\",\n" +
				"  \"timestamp\": \"2026-02-13T12:40:00Z\"\n" +
				"}"));
		assertEquals("ATENDIMENTO_FINALIZADO", finalizadoResp.path("type").asText());
		assertEquals(TOPIC, finalizadoResp.path("topic").asText());
		awaitEndOffsetAtLeast(startEndOffset + 3);

		JsonNode expiradaResp = MAPPER.readTree(postJson(baseUrl + "/senhas/expirada", "{\n" +
				"  \"nrSeqAtendimento\": 100,\n" +
				"  \"unidadeAtendimento\": \"UPA3\",\n" +
				"  \"timestamp\": \"2026-02-13T12:50:00Z\"\n" +
				"}"));
		assertEquals("SENHA_EXPIRADA", expiradaResp.path("type").asText());
		assertEquals(TOPIC, expiradaResp.path("topic").asText());
		awaitEndOffsetAtLeast(startEndOffset + 4);

		JsonNode priorizadaResp = MAPPER.readTree(postJson(baseUrl + "/senhas/priorizada", "{\n" +
				"  \"nrSeqAtendimento\": 100,\n" +
				"  \"unidadeAtendimento\": \"UPA3\",\n" +
				"  \"motivo\": \"Triagem indicou prioridade\",\n" +
				"  \"timestamp\": \"2026-02-13T13:00:00Z\"\n" +
				"}"));
		assertEquals("SENHA_PRIORIZADA", priorizadaResp.path("type").asText());
		assertEquals(TOPIC, priorizadaResp.path("topic").asText());
		awaitEndOffsetAtLeast(startEndOffset + 5);

		Set<String> expectedTypes = Set.of(
				"MEDICO_ENTRA_NO_PONTO",
				"RETIRADA_DE_SENHA",
				"ATENDIMENTO_FINALIZADO",
				"SENHA_EXPIRADA",
				"SENHA_PRIORIZADA"
		);
		long endOffset = readEndOffset();
		DrainResult drain = drainMessagesByType(expectedTypes, endOffset);
		if (drain.foundByType().size() != expectedTypes.size()) {
			var missing = new java.util.HashSet<>(expectedTypes);
			missing.removeAll(drain.foundByType().keySet());
			fail("Não encontrou todos os tipos no Kafka. Faltando=" + missing
					+ "; encontrados=" + drain.foundByType().keySet()
					+ "; observados=" + drain.observedTypeCounts()
					+ "; totalRecords=" + drain.totalRecords()
					+ "; startOffset=" + startEndOffset + "; endOffset=" + endOffset);
		}
		List<JsonNode> messages = new java.util.ArrayList<>(drain.foundByType().values());

		assertHasEvent(messages, "MEDICO_ENTRA_NO_PONTO", "123", node -> {
			assertEquals("UPA1", node.at("/payload/unidadeAtendimento").asText());
			assertEquals("123", node.at("/payload/codIdColaborador").asText());
		});

		assertHasEvent(messages, "RETIRADA_DE_SENHA", "1", node -> {
			assertEquals("UPA2", node.at("/payload/unidadeAtendimento").asText());
			assertEquals(1L, node.at("/payload/codCadastroSusPaciente").asLong());
			assertEquals(nrSenhaUPA2_1, node.at("/payload/nrSenhaAtendimento").asLong());
		});

		assertHasEvent(messages, "ATENDIMENTO_FINALIZADO", "100", node -> {
			assertEquals("UPA1", node.at("/payload/unidadeAtendimento").asText());
			assertEquals("123", node.at("/payload/codIdColaborador").asText());
		});

		assertHasEvent(messages, "SENHA_EXPIRADA", "100", node ->
				assertEquals("UPA3", node.at("/payload/unidadeAtendimento").asText()));

		assertHasEvent(messages, "SENHA_PRIORIZADA", "100", node -> {
			assertEquals("UPA3", node.at("/payload/unidadeAtendimento").asText());
			assertEquals("Triagem indicou prioridade", node.at("/payload/motivo").asText());
		});
	}

	@Test
	void shouldGenerateSenhaSequencePerUnidadeAtendimento() throws Exception {
		String baseUrl = "http://localhost:" + port + "/api/events/senhas/retirada";

		long upa1_1 = getSenhaNumero(baseUrl, 1, "UPA1");
		long upa2_1 = getSenhaNumero(baseUrl, 1, "UPA2");
		long upa1_2 = getSenhaNumero(baseUrl, 1, "UPA1");

		assertEquals(1L, upa1_1);
		assertEquals(1L, upa2_1);
		assertEquals(2L, upa1_2);
	}

	private long getSenhaNumero(String url, long codSus, String unidade) throws Exception {
		String resp = postJson(url, "{\n" +
				"  \"codCadastroSusPaciente\": " + codSus + ",\n" +
				"  \"unidadeAtendimento\": \"" + unidade + "\"\n" +
				"}");
		JsonNode body = MAPPER.readTree(resp);
		return body.get("nrSenhaAtendimento").asLong();
	}

	private static String postJson(String url, String json) throws Exception {
		HttpRequest request = HttpRequest.newBuilder()
				.uri(URI.create(url))
				.header("Content-Type", "application/json")
				.POST(HttpRequest.BodyPublishers.ofString(json))
				.build();
		HttpResponse<String> resp = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
		if (resp.statusCode() != HttpStatus.ACCEPTED.value()) {
			fail("Esperava HTTP 202, mas recebi " + resp.statusCode() + " em " + url + ". Body=" + resp.body());
		}
		assertNotNull(resp.body());
		return resp.body();
	}

	private static void createTopicIfNeeded() throws Exception {
		Properties props = new Properties();
		props.put("bootstrap.servers", KAFKA.getBootstrapServers());
		try (AdminClient admin = AdminClient.create(props)) {
			admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1))).all().get();
		}
	}

	private static Consumer<String, String> createConsumer() {
		Properties props = new Properties();
		props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
		props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID());
		props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
		props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
		props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
		return new KafkaConsumer<>(props);
	}

	private long readEndOffset() {
		try (Consumer<String, String> c = createConsumer()) {
			TopicPartition tp = new TopicPartition(TOPIC, 0);
			c.assign(List.of(tp));
			c.poll(Duration.ofMillis(50));
			return c.endOffsets(List.of(tp)).get(tp);
		}
	}

	private void awaitEndOffsetAtLeast(long expectedEndOffset) {
		long deadlineMs = System.currentTimeMillis() + 20_000;
		long lastSeen = -1;
		while (System.currentTimeMillis() < deadlineMs) {
			lastSeen = readEndOffset();
			if (lastSeen >= expectedEndOffset) {
				return;
			}
			try {
				Thread.sleep(200);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				throw new AssertionError(e);
			}
		}
		fail("Kafka endOffset não avançou. Esperado >= " + expectedEndOffset + ", atual=" + lastSeen);
	}

	private record DrainResult(
			java.util.Map<String, JsonNode> foundByType,
			java.util.Map<String, Integer> observedTypeCounts,
			int totalRecords
	) {
	}

	private DrainResult drainMessagesByType(Set<String> expectedTypes, long endOffsetExclusive) throws Exception {
		long deadlineMs = System.currentTimeMillis() + 30_000;
		var foundByType = new java.util.HashMap<String, JsonNode>(expectedTypes.size());
		var observedTypeCounts = new java.util.HashMap<String, Integer>();
		int totalRecords = 0;
		while (System.currentTimeMillis() < deadlineMs
				&& (consumer.position(topicPartition) < endOffsetExclusive)
				&& foundByType.size() < expectedTypes.size()) {
			ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
			for (var record : records) {
				totalRecords++;
				JsonNode node = MAPPER.readTree(record.value());
				String type = node.path("type").asText("<null>");
				observedTypeCounts.merge(type, 1, Integer::sum);
				if (!"<null>".equals(type) && expectedTypes.contains(type)) {
					foundByType.putIfAbsent(type, node);
				}
			}
		}
		return new DrainResult(foundByType, observedTypeCounts, totalRecords);
	}

	// Usamos assign/seek por offset no beforeEach (sem rebalance), então não precisamos de resetConsumerToEnd().

	private interface NodeAssert {
		void accept(JsonNode node) throws Exception;
	}

	private static void assertHasEvent(List<JsonNode> nodes, String type, String keyExpected, NodeAssert extraAsserts) throws Exception {
		for (JsonNode node : nodes) {
			if (type.equals(node.get("type").asText())) {
				assertNotNull(node.get("eventId"));
				assertNotNull(node.get("occurredAt"));
				// Key não fica no JSON (é Kafka key). Para validar key, usamos a coerência com o payload
				// (o producer usa key = id). Aqui checamos que o payload contém o id esperado.
				if ("RETIRADA_DE_SENHA".equals(type)) {
					assertEquals(Long.parseLong(keyExpected), node.at("/payload/codCadastroSusPaciente").asLong());
				} else if (type.startsWith("MEDICO_")) {
					assertEquals(keyExpected, node.at("/payload/codIdColaborador").asText());
				} else {
					assertEquals(Long.parseLong(keyExpected), node.at("/payload/nrSeqAtendimento").asLong());
				}
				extraAsserts.accept(node);
				return;
			}
		}
		fail("Não encontrou evento do tipo " + type);
	}
}
