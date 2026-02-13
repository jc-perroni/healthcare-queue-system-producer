# PostgreSQL local (healthcoredb)

Este container sobe um PostgreSQL e executa o `script.sql` automaticamente na primeira inicialização (quando o volume estiver vazio).

## Build da imagem

A partir da raiz do repositório:

```bash
docker build -f docker/postgres/Dockerfile -t healthcore-postgres:18 .
```

## Observações

- Se você já subiu o container antes e quer reexecutar o `script.sql`, precisa remover o volume (ou usar outro), porque os scripts em `/docker-entrypoint-initdb.d` só rodam quando o diretório de dados está vazio:

```bash
docker rm -f postgres
docker volume rm pgdata
```
