# 01. Anatomia de Agentes "Always-On" (Event-Driven + Durable Agents)

> [!IMPORTANT]
> **Princípio Central:** Um agente *always-on* não é um processo em `while True: sleep()`. Ele é uma **entidade lógica persistente** cujo tempo de espera é totalmente desacoplado do tempo de computação: consome zero CPU/tokens enquanto suspenso e desperta reativamente apenas quando um evento relevante ou timer vence.

---

## 1. De "Request-Response" para "Virtual Actors com Loop Agêntico"

Na maioria das aplicações iniciais de IA, o agente funciona como uma função HTTP síncrona (ou SSE): o usuário envia um prompt, o grafo roda por alguns segundos e encerra.

Quando precisamos de **proatividade e objetivos de longo horizonte** (*Long-Horizon Agents*) — como monitorar incidentes de infraestrutura, conduzir *onboarding* de clientes por semanas, acompanhar *pull requests* ou rastrear metas operacionais — o modelo mental correto na engenharia de sistemas distribuídos é a convergência de quatro padrões clássicos:

1. **Event-Driven Architecture (EDA):** Tudo que desperta o agente é um evento imutável (`UserMessageReceived`, `WebhookReceived`, `FollowUpTimerFired`, `TaskStatusChanged`).
2. **Virtual Actor Pattern (Orleans / Erlang / Temporal Entities):** Cada objetivo, sessão ou conta monitorada possui uma identidade única (`entity_id`, ex.: `goal:42` ou `incident:901`) que processa um evento por vez em sua caixa de entrada lógica (*mailbox*).
3. **Stateless Compute + Stateful Memory:** Os *workers* não guardam nada em RAM entre turnos; eles hidratam o contexto a partir do banco, rodam um turno de raciocínio/tools, gravam o novo checkpoint e voltam a dormir.
4. **Transactional Inbox/Outbox + Durable Timers:** Nenhum evento de entrada se perde em picos de carga, nenhum efeito externo de saída duplica em *retries*, e o próprio agente pode agendar seu próximo despertar no futuro.

---

## 2. Diagrama Completo do Fluxo Reativo

```mermaid
flowchart LR
    subgraph Fontes["Fontes de Eventos"]
        U["Usuário (Chat / Slack / WhatsApp)"]
        W["Webhooks Externos (GitHub, CRM, APIs)"]
        TF["Timers Vencidos"]
    end

    U --> IN["1. Event Inbox<br/>(Persistência + Deduplicação)"]
    W --> IN
    TF --> IN

    IN --> WK["2. Worker Pool<br/>(Lease por Entity + Retries)"]
    WK --> PF{"Wakeup Gate<br/>(Heurística Barata)"}
    PF -->|"Irrelevante / Cooldown"| ACK["Ack & Volta a Dormir<br/>(0 Tokens)"]
    PF -->|"Relevante"| AR["3. Agent Runtime<br/>(LangGraph / LLM / Tools)"]

    AR <--> MEM[("4. Memória<br/>(Checkpoints + Estado Semântico)")]
    AR --> TM["5. Durable Timers<br/>(Agenda Follow-up Futuro)"]
    TM -.->|"Quando vencer"| TF

    AR --> OUT["6. Transactional Outbox<br/>(Idempotency Key)"]
    OUT --> DISP["Dispatcher"]
    OUT_DEST["Slack / WhatsApp / E-mail / APIs"]
    DISP --> OUT_DEST
```

---

## 3. Papel Detalhado dos 6 Componentes

| Componente | Responsabilidade | O que acontece se faltar? | Implementações Típicas |
| :--- | :--- | :--- | :--- |
| **1. Event Inbox** | Porta de entrada durável; absorve picos (*backpressure*) e deduplica entregas repetidas por `idempotency_key`. | Webhooks perdidos quando o LLM oscila ou *rate limits* estouram (HTTP 429). | Postgres (`SKIP LOCKED`), Redis Streams, RabbitMQ, Kafka, Temporal Signals |
| **2. Workers** | Retiram eventos respeitando serialização por `entity_id`, aplicam *retries* com *backoff* e controlam concorrência global. | *Race conditions* sobrescrevendo estado ou exaustão da cota da API do LLM. | Temporal Workers, BullMQ, Celery, Inngest, Asyncio Workers |
| **3. Wakeup Gate & Runtime** | Filtra eventos triviais sem gastar LLM; quando necessário, hidrata o grafo, chama *tools* e decide o próximo estado. | Explosão de custos de inferência a cada micro-evento ou webhook ruidoso. | Regras determinísticas + LangGraph, PydanticAI ou SDK nativo |
| **4. Memória** | Guarda o estado semântico: objetivo atual, histórico resumido, checkpoints do grafo e versão de estado (*fencing*). | O agente sofre "amnésia" entre despertares ou repete ações já feitas. | PostgreSQL + `pgvector`, `AsyncPostgresSaver` (LangGraph), Redis |
| **5. Timers / Follow-ups** | Ferramenta (`schedule_followup`) que permite ao agente agendar um evento futuro para si mesmo sem manter processo vivo. | Impossibilidade de proatividade temporal ("verificar daqui a 24h se o deploy estabilizou"). | Tabela `alwayson_timers` indexada, Temporal `workflow.sleep`, Delayed Queues |
| **6. Outbox** | Persiste intenções de saída na mesma transação da mudança de estado e garante envio idempotente ao mundo externo. | Usuário recebe 3 mensagens idênticas no Slack/WhatsApp quando um worker sofre *retry*. | Tabela `alwayson_outbox` + Relay Worker com `idempotency_key` |
