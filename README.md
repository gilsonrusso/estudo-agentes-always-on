# ⚡ Estudo Aprofundado & Laboratório: Agentes de IA "Always-On"

Repositório de estudo arquitetural e laboratórios práticos sobre **Agentes de Longa Duração (*Long-Horizon / Always-On Agents*)**, explorando **Event-Driven Architecture (EDA)**, **Virtual Actors**, **Durable Execution** e **Transactional Inbox/Outbox** de forma 100% agnóstica de domínio.

> 🏛️ **Comece pelo Guia Mestre Conceitual & Arquitetural:**  
> Leia a explicação passo a passo completa (conceito, analogias, fluxo dos 5 estágios, os 4 escudos contra falhas distribuídas, Temporal vs. LangGraph vs. Brokers e Matriz de Decisão do Arquiteto) em **[GUIA_MESTRE_ARQUITETURA.md](file:///home/gilson-russo/development/personal/estudo-agentes-always-on/GUIA_MESTRE_ARQUITETURA.md)**.

---

## 🗺️ Mapa da Trilha de Aprendizado

```mermaid
flowchart TD
    subgraph M1["Módulo 1: Fundamentos Arquiteturais"]
        F1["01. Anatomia Always-On & Virtual Actors"] --> F2["02. Memória Semântica vs Execução Durável"]
    end

    subgraph M2["Módulo 2: Desafios Críticos de Produção"]
        D1["01. Concorrência, Falha de TTL Locks & Fencing/OCC"] --> D2["02. Transactional Inbox/Outbox & Idempotência"]
        D2 --> D3["03. Guardrails de Timers, Stale Generation & Custos"]
    end

    subgraph M3["Módulo 3: Topologias de Produção & Laboratórios"]
        T1["01. Matriz de Decisão: 3 Tiers de Arquitetura"]
        L1["Lab 01: Core Loop Completo em Python + SQLite ACID"]
        L2["Lab 02: Tier 1 Postgres-Native (SKIP LOCKED + Advisory Locks)"]
        L3["Lab 03: Tier 3 Temporal Entity Workflow + LangGraph"]
        T1 --> L1 --> L2 --> L3
    end

    M1 --> M2 --> M3
```

---

## 📚 Índice da Documentação

### Módulo 1: Fundamentos
- [01. Anatomia de Agentes Always-On (Inbox, Workers, Wakeup Gate, Memory, Timers, Outbox)](file:///home/gilson-russo/development/personal/estudo-agentes-always-on/docs/01-fundamentos/01-anatomia-always-on-agent.md)
- [02. Memória do Agente vs. Execução Durável (E como evitar a Armadilha do Estado Duplo)](file:///home/gilson-russo/development/personal/estudo-agentes-always-on/docs/01-fundamentos/02-memoria-vs-execucao-duravel.md)

### Módulo 2: Desafios Críticos de Engenharia Distribuída
- [01. Concorrência na Memória: Por que Locks com TTL falham com LLMs, OCC e Fencing Tokens](file:///home/gilson-russo/development/personal/estudo-agentes-always-on/docs/02-desafios-criticos/01-concorrencia-e-fencing.md)
- [02. Idempotência de Ponta a Ponta: Transactional Inbox & Outbox](file:///home/gilson-russo/development/personal/estudo-agentes-always-on/docs/02-desafios-criticos/02-idempotencia-e-outbox.md)
- [03. Guardrails de Timers, Invalidação por `stage_generation` e Controle de Custos](file:///home/gilson-russo/development/personal/estudo-agentes-always-on/docs/02-desafios-criticos/03-guardrails-timers-e-custos.md)

### Módulo 3: Topologias & Laboratórios Práticos
- [01. Topologias de Produção em 3 Tiers e Matriz de Decisão (Postgres-Native vs Broker vs Temporal)](file:///home/gilson-russo/development/personal/estudo-agentes-always-on/docs/03-padroes-e-topologias/01-tiers-de-arquitetura-em-producao.md)
- [02. Oficina Prática: 4 Casos Reais de Decisão Arquitetural e Review Crítico](file:///home/gilson-russo/development/personal/estudo-agentes-always-on/docs/03-padroes-e-topologias/02-oficina-casos-reais-tiers.md)
- [Lab 01: Simulador Completo Always-On em Python 3.12 + SQLite ACID (Zero Dependências)](file:///home/gilson-russo/development/personal/estudo-agentes-always-on/labs/01-core-loop-memoria-sqlite/README.md)
- [Lab 02: Produção Tier 1 — Schema & Queries Postgres-Native (`SKIP LOCKED` + Advisory Locks)](file:///home/gilson-russo/development/personal/estudo-agentes-always-on/labs/02-postgres-native-always-on/README.md)
- [Lab 03: Produção Tier 3 — Temporal Entity Workflow (`SignalWithStart` + `Continue-As-New`)](file:///home/gilson-russo/development/personal/estudo-agentes-always-on/labs/03-temporal-langgraph-entity/README.md)
- [Lab 04: Ecossistema Enterprise Completo — Apache Kafka + Temporal + Ollama IA + PostgreSQL 16 + RabbitMQ](file:///home/gilson-russo/development/personal/estudo-agentes-always-on/labs/04-enterprise-ecossistema-completo/README.md)

---

## 🚀 Quickstart

### 1. Rodar imediatamente o Lab 01 (sem Docker nem pacotes externos)
```bash
cd /home/gilson-russo/development/personal/estudo-agentes-always-on
python3 labs/01-core-loop-memoria-sqlite/run_lab01.py
```

### 2. Preparar ambiente Python com `uv` (para Labs 02 e 03)
```bash
cp .env.example .env
uv sync
```

### 3. Subir infraestrutura local (PostgreSQL 16 + pgvector, Redis 7, Temporal + UI)
```bash
docker compose up -d
# PostgreSQL: localhost:5435
# Redis:      localhost:6382
# Temporal:   localhost:7233 (UI em http://localhost:8088)
```
