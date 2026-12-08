# 01. Topologias de Produção em 3 Tiers e Matriz de Decisão

Um erro arquitetural frequente ao estudar agentes *always-on* é tentar subir **RabbitMQ + Kafka + Temporal + Redis + LangGraph + PostgreSQL** simultaneamente desde o primeiro dia. Isso gera sobreposição de responsabilidades e alto custo cognitivo/operacional.

Na prática, existem **três topologias progressivas (Tiers)** para implementar exatamente os mesmos 6 componentes conceituais, variando conforme escala, volume de eventos e maturidade operacional.

---

## 1. Visão Comparativa dos 3 Tiers

| Critério | Tier 1: Postgres-Native (Pragmático / ACID) | Tier 2: Message Broker + Stateless Workers | Tier 3: Durable Entity Orchestration |
| :--- | :--- | :--- | :--- |
| **Stack Típica** | FastAPI + LangGraph + **PostgreSQL 16+** (`SKIP LOCKED` + Advisory Locks + Timers + Outbox) | **RabbitMQ / SQS / Redis Streams** + Workers Python/Node + LangGraph + Postgres | **Temporal / Restate / Trigger.dev** + Workers (Activities com LangGraph) + Postgres |
| **Infraestrutura Extra** | **Zero** além do PostgreSQL | 1 Message Broker | Cluster de Orquestração Durável (ex.: Temporal + UI) |
| **Garantia de Ator Único** | `pg_try_advisory_xact_lock` + `version` (OCC) | Filas particionadas por `entity_id` + OCC | **Nativo** (1 `WorkflowId` por `entity_id`) |
| **Implementação de Timers** | Tabela SQL indexada (`WHERE status = 'SCHEDULED'`) | Delayed Queues / Redis ZSET / Poller SQL | **Nativo** (`workflow.wait_condition` com timeout durável) |
| **Observabilidade de Fluxo** | Tabelas SQL de auditoria + OpenTelemetry / Opik | Dashboards de fila + OpenTelemetry / Opik | **UI de Replay de Workflows** (estado vivo de cada agente) + Opik |
| **Escala Confortável** | Dezenas a ~10.000 entidades ativas; até ~500 evt/s | Alta vazão de eventos (milhares evt/s) e múltiplos microsserviços consumidores | Dezenas/centenas de milhares de agentes vivendo por semanas ou meses |

---

## 2. Quando NÃO Misturar Broker + Temporal?

```mermaid
flowchart TD
    Q1{"Você já possui um barramento de eventos<br/>(Kafka / RabbitMQ) com múltiplos consumidores?"}
    Q1 -->|"Não"| Q2{"Quantas entidades simultâneas<br/>e quão complexos são os fluxos?"}
    Q1 -->|"Sim"| T2B["Broker distribui eventos de domínio;<br/>Considere Tier 2 ou um Relay leve para Temporal"]

    Q2 -->|"Até ~10k entidades,<br/>foco em simplicidade"| T1["Tier 1: Postgres-Native<br/>(Lab 02)"]
    Q2 -->|"Dezenas de milhares de agentes,<br/>timers de meses, Sagas complexas"| T3["Tier 3: Temporal Entity Workflows<br/>(Lab 03)"]
```

> [!TIP]
> **Por que o Temporal dispensa um broker separado na frente dele na maioria dos casos?**
> Porque o próprio servidor do Temporal já persiste `Task Queues`, entrega `Signals` de forma durável para o `WorkflowId` correto, gerencia *retries* com *backoff* exponencial e escala *workers* horizontalmente. Adicionar RabbitMQ apenas para colocar mensagens dentro do Temporal só faz sentido quando múltiplos outros sistemas fora do runtime de agentes também precisam assinar o mesmo evento (*fan-out* pub/sub).

---

## 3. Evolução Limpa Entre Tiers (Contratos Desacoplados)

Se você modelar o núcleo do seu agente como uma função pura/declarativa:

```python
decision = await agent.decide(memory_snapshot, incoming_events)
```

Você consegue começar no **Tier 1 (Postgres-Native — Lab 02)** em uma tarde e, se a carga crescer 50x no futuro, migrar o *envelope operacional* para o **Tier 3 (Temporal — Lab 03)** mantendo intactos o grafo do agente, os prompts, as *tools* idempotentes e os *guardrails* de custo!
