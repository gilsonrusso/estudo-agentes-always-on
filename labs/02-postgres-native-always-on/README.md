# Lab 02 (Etapa 3): Produção Real com PostgreSQL 16 + Escala Horizontal + IA Local

Neste laboratório saímos do SQLite em memória e subimos para uma arquitetura **Tier 1 de Produção** usando **PostgreSQL 16 real no Docker** + **Múltiplos Workers concorrentes** + **LLM Real via Ollama (`qwen3.5:4b`)**.

## Arquivos deste Lab
- [schema.sql](file:///home/gilson-russo/development/personal/estudo-agentes-always-on/labs/02-postgres-native-always-on/schema.sql) — As 4 tabelas profissionais no PostgreSQL 16 com índices parciais e suporte a *Claim/Lease* (`PROCESSING` + `locked_until`).
- [passo_03_postgres_multiworker_ia.py](file:///home/gilson-russo/development/personal/estudo-agentes-always-on/labs/02-postgres-native-always-on/passo_03_postgres_multiworker_ia.py) — Script 100% comentado demonstrando ao vivo:
  1. **Padrão Claim -> Think -> Commit** (nunca segurar transação SQL aberta durante chamada de LLM!);
  2. **Batch Coalescing** (juntar 3 mensagens rápidas do mesmo cliente em 1 única chamada de IA);
  3. **`FOR UPDATE SKIP LOCKED` + `pg_try_advisory_xact_lock`** (2 workers atendendo clientes diferentes em paralelo sem brigar pelo mesmo cliente);
  4. **Structured Output com IA Real** (Ollama preenchendo decisão JSON tipada com Pydantic, agendando timer real no Postgres).
- [worker_skeleton.py](file:///home/gilson-russo/development/personal/estudo-agentes-always-on/labs/02-postgres-native-always-on/worker_skeleton.py) — Referência isolada das queries SQL de promoção de timers e consumo.

## Como Executar

```bash
cd /home/gilson-russo/development/personal/estudo-agentes-always-on
docker compose up -d postgres
uv run python labs/02-postgres-native-always-on/passo_03_postgres_multiworker_ia.py
```
