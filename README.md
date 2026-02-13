# Healthcare Queue System — Producer

Este projeto é o **producer** do sistema de fila desenvolvido para fins acadêmicos da pós-graduação FIAP - Arquitetura Java, como feature para o SUS. Ele expõe endpoints HTTP e, ao serem acionados, **publica eventos no Kafka** usando um envelope padronizado. Para o caso de **retirada de senha**, ele usa o **Redis** para gerar um número sequencial (`seq:senha`).

Para o ambiente de homologação, todos os componentes da solução (broker de mensageria, cache, banco de dados e o microsserviço Producer) serão executados de forma conjunta em um ambiente controlado, facilitando testes, integração e validação do sistema.
Em ambiente de produção, a arquitetura será cloud-native, com cada componente implantado de forma independente, permitindo escalabilidade, isolamento de responsabilidades, maior resiliência e melhor aproveitamento dos recursos de infraestrutura.

## Stack local (Docker)

Subir infraestrutura local (PostgreSQL + Redis + Kafka em KRaft):

```bash
docker compose up -d --build
```

Redis no compose:

- O serviço `redis` roda como **single-node** (porta `6379`) com **AOF habilitado**.
- A sequência de senhas é gerada via `INCR` (atômico) por unidade.

Status:

```bash
docker compose ps
```

> Observação: o Postgres executa o arquivo `script.sql` automaticamente na primeira inicialização do volume.

## Rodar a aplicação

No módulo Spring:

```bash
cd sus.fiap.producer
./mvnw spring-boot:run
```

O projeto lê variáveis de ambiente de `sus.fiap.producer/.env` via `spring.config.import`.

## Como os eventos são publicados

- **Topic**: `healthcare.queue.events.v1` (configurável por `KAFKA_TOPIC_EVENTS`)
- **Key** (Kafka message key): varia por endpoint (ver abaixo)
- **Value**: JSON com envelope:

```json
{
  "eventId": "<uuid>",
  "type": "<EventType>",
  "occurredAt": "<instant>",
  "payload": {}
}
```

- Serializer: `org.springframework.kafka.support.serializer.JsonSerializer`
- Header de tipo desabilitado: `spring.kafka.producer.properties.spring.json.add.type.headers=false`

## Endpoints e o que acontece em cada um

Base path: `POST http://localhost:8080/api/events`

Em todos os endpoints:

- O campo `timestamp` no request é **opcional**. Se não vier, o sistema usa `Instant.now()`.
- O campo `unidadeAtendimento` no request é **obrigatório** (ex.: `UPA1`, `UPA2`, `UPA3`) e também é enviado no `payload` publicado no Kafka.
- A resposta HTTP é **202 (Accepted)** com `eventId`, `type`, `occurredAt`, `topic` e `key`.

### 1) Evento — Médico entra no ponto

- Endpoint: `POST /medicos/entra-no-ponto`
- Publica no Kafka:
  - `type`: `MEDICO_ENTRA_NO_PONTO`
  - `key`: `codIdColaborador`
  - `payload`: `{ codIdColaborador, timestamp }`

Request (exemplo):

```bash
curl -i -X POST http://localhost:8080/api/events/medicos/entra-no-ponto \
  -H 'Content-Type: application/json' \
  -d '{
    "codIdColaborador": "123",
    "unidadeAtendimento": "UPA1",
    "timestamp": "2026-02-13T12:10:00Z"
  }'
```

Mensagem publicada (exemplo):

```json
{
  "eventId": "2f6f5a3c-7ac4-4d0b-9c5a-1b4d832d8f12",
  "type": "MEDICO_ENTRA_NO_PONTO",
  "occurredAt": "2026-02-13T12:10:00Z",
  "payload": {
    "codIdColaborador": "123",
    "unidadeAtendimento": "UPA1",
    "timestamp": "2026-02-13T12:10:00Z"
  }
}
```

### 2) Evento — Médico sai do ponto

- Endpoint: `POST /medicos/sai-do-ponto`
- Publica no Kafka:
  - `type`: `MEDICO_SAI_DO_PONTO`
  - `key`: `codIdColaborador`
  - `payload`: `{ codIdColaborador, timestamp }`

Request (exemplo):

```bash
curl -i -X POST http://localhost:8080/api/events/medicos/sai-do-ponto \
  -H 'Content-Type: application/json' \
  -d '{
    "codIdColaborador": "123",
    "unidadeAtendimento": "UPA1"
  }'
```

Mensagem publicada (exemplo):

```json
{
  "eventId": "f6a18b4d-17a4-4b95-a191-2e4a94d5c7b7",
  "type": "MEDICO_SAI_DO_PONTO",
  "occurredAt": "2026-02-13T12:20:00Z",
  "payload": {
    "codIdColaborador": "123",
    "unidadeAtendimento": "UPA1",
    "timestamp": "2026-02-13T12:20:00Z"
  }
}
```

### 3) Evento — Retirada de Senha

- Endpoint: `POST /senhas/retirada`
- O que acontece:
  1. Gera `nrSenhaAtendimento` com Redis por unidade (`INCR seq:senha:<UNIDADE>`; ex.: `seq:senha:UPA1`).
  2. Publica o evento no Kafka com o mínimo de dados necessários.
  3. O processamento/enriquecimento (ex.: buscar dados do paciente e aplicar regras assíncronas) fica para o **consumer**.

- Publica no Kafka:
  - `type`: `RETIRADA_DE_SENHA`
  - `key`: `codCadastroSusPaciente` (string)
  - `payload`:
    - `nrSenhaAtendimento` (gerado pelo Redis)
    - `codCadastroSusPaciente`
    - `timestamp`

Request (exemplo):

```bash
curl -i -X POST http://localhost:8080/api/events/senhas/retirada \
  -H 'Content-Type: application/json' \
  -d '{
    "codCadastroSusPaciente": 1,
    "unidadeAtendimento": "UPA1"
  }'
```

Mensagem publicada (exemplo):

```json
{
  "eventId": "b5e0307e-9f1e-41c1-9d23-8f64b5c4b645",
  "type": "RETIRADA_DE_SENHA",
  "occurredAt": "2026-02-13T12:30:00Z",
  "payload": {
    "nrSenhaAtendimento": 42,
    "codCadastroSusPaciente": 1,
    "unidadeAtendimento": "UPA2",
    "timestamp": "2026-02-13T12:30:00Z"
  }
}
```

### 4) Evento — Atendimento Finalizado

- Endpoint: `POST /atendimentos/finalizado`
- Publica no Kafka:
  - `type`: `ATENDIMENTO_FINALIZADO`
  - `key`: `nrSeqAtendimento` (string)
  - `payload`: `{ nrSeqAtendimento, codIdColaborador, timestamp }`

Request (exemplo):

```bash
curl -i -X POST http://localhost:8080/api/events/atendimentos/finalizado \
  -H 'Content-Type: application/json' \
  -d '{
    "nrSeqAtendimento": 100,
    "codIdColaborador": "123",
    "unidadeAtendimento": "UPA1"
  }'
```

Mensagem publicada (exemplo):

```json
{
  "eventId": "58d27c6a-9c86-450f-a9aa-1d3c22f1994c",
  "type": "ATENDIMENTO_FINALIZADO",
  "occurredAt": "2026-02-13T12:40:00Z",
  "payload": {
    "nrSeqAtendimento": 100,
    "codIdColaborador": "123",
    "unidadeAtendimento": "UPA1",
    "timestamp": "2026-02-13T12:40:00Z"
  }
}
```

### 5) Evento — Senha expirada

- Endpoint: `POST /senhas/expirada`
- Publica no Kafka:
  - `type`: `SENHA_EXPIRADA`
  - `key`: `nrSeqAtendimento` (string)
  - `payload`: `{ nrSeqAtendimento, timestamp }`

Request (exemplo):

```bash
curl -i -X POST http://localhost:8080/api/events/senhas/expirada \
  -H 'Content-Type: application/json' \
  -d '{
    "nrSeqAtendimento": 100,
    "unidadeAtendimento": "UPA3"
  }'
```

Mensagem publicada (exemplo):

```json
{
  "eventId": "0f0b85de-51c5-49c3-b3b5-b1697dbb13be",
  "type": "SENHA_EXPIRADA",
  "occurredAt": "2026-02-13T12:50:00Z",
  "payload": {
    "nrSeqAtendimento": 100,
    "unidadeAtendimento": "UPA3",
    "timestamp": "2026-02-13T12:50:00Z"
  }
}
```

### 6) Evento — Senha priorizada

- Endpoint: `POST /senhas/priorizada`
- Publica no Kafka:
  - `type`: `SENHA_PRIORIZADA`
  - `key`: `nrSeqAtendimento` (string)
  - `payload`: `{ nrSeqAtendimento, motivo, timestamp }`

Request (exemplo):

```bash
curl -i -X POST http://localhost:8080/api/events/senhas/priorizada \
  -H 'Content-Type: application/json' \
  -d '{
    "nrSeqAtendimento": 100,
    "unidadeAtendimento": "UPA3",
    "motivo": "Triagem indicou prioridade"
  }'
```

Mensagem publicada (exemplo):

```json
{
  "eventId": "a4db61bb-9fe3-4f24-8f06-9df76a5c70e6",
  "type": "SENHA_PRIORIZADA",
  "occurredAt": "2026-02-13T13:00:00Z",
  "payload": {
    "nrSeqAtendimento": 100,
    "unidadeAtendimento": "UPA3",
    "motivo": "Triagem indicou prioridade",
    "timestamp": "2026-02-13T13:00:00Z"
  }
}
```

## Ver mensagens no Kafka (debug local)

Consumir o tópico de dentro do container Kafka:

```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:29092 \
  --topic healthcare.queue.events.v1 \
  --from-beginning
```
