# 02. Idempotência de Ponta a Ponta: Transactional Inbox & Outbox

Em sistemas distribuídos orientados a eventos, a entrega *exatamente uma vez* (*exactly-once delivery*) na rede pura é impossível; o que construímos na prática é **At-Least-Once Delivery + Idempotent Processing = Effectively-Once**.

Em agentes *always-on*, precisamos dessa garantia nas duas pontas: **na entrada (Inbox)** e **na saída (Outbox + Tools)**.

---

## 1. Transactional Inbox (Deduplicação na Entrada)

Webhooks externos (GitHub, Stripe, WhatsApp, Slack) e *brokers* (SQS, RabbitMQ) reenviam mensagens sempre que há *timeout* de rede.

```sql
CREATE TABLE alwayson_event_inbox (
    id BIGSERIAL PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE, -- Ex: "webhook:gh:99812" ou hash determinístico
    entity_id TEXT NOT NULL,              -- Ex: "goal:42"
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

Ao receber um evento:
```sql
INSERT INTO alwayson_event_inbox (idempotency_key, entity_id, event_type, payload)
VALUES ($1, $2, $3, $4)
ON CONFLICT (idempotency_key) DO NOTHING;
```
Se o evento já entrou antes, ele é descartado silenciosamente na porta, sem acordar o agente nem gastar tokens.

---

## 2. O Problema do "Dual Write" na Saída do Agente

Imagine que ao terminar o turno, o worker faça:
1. `await slack_api.post_message(...)` (Sucesso!)
2. `await db.commit_agent_checkpoint(...)` (**Falha de rede no banco!**)

No *retry* do evento, o worker rodará o agente de novo e enviará **a segunda mensagem repetida** ao usuário!

Se você inverter a ordem (comitar no banco primeiro e chamar o Slack depois), e o processo morrer entre o passo 1 e o passo 2, a mensagem **nunca é enviada**!

---

## 3. Padrão Transactional Outbox Aplicado a Agentes

A solução canônica é gravar **tudo na mesma transação ACID** do banco de dados:

```mermaid
sequenceDiagram
    participant W as Agent Worker
    participant DB as PostgreSQL (ACID)
    participant D as Outbox Dispatcher
    participant EXT as Canal Externo (Slack / WhatsApp / Webhook)

    W->>DB: BEGIN TRANSACTION
    W->>DB: 1. Marca evento(s) da Inbox como PROCESSED
    W->>DB: 2. Atualiza Memória do Agente (WHERE version = expected)
    W->>DB: 3. Agenda próximo Timer em alwayson_timers
    W->>DB: 4. Insere notificação em alwayson_outbox (idempotency_key)
    W->>DB: COMMIT

    loop Relay Assíncrono
        D->>DB: Lê registros PENDING da alwayson_outbox (SKIP LOCKED)
        D->>EXT: POST /messages (Header: Idempotency-Key: outbox_key)
        EXT-->>D: 200 OK
        D->>DB: Marca registro como SENT
    end
```

### E quanto às Tools chamadas *durante* o raciocínio do Agente?
- **Tools de Leitura (`read_only`):** Podem ser chamadas livremente durante o turno (ex.: consultar métricas, ler logs, buscar documentos na base vetorial).
- **Tools de Escrita / Mutação:**
  1. Sempre que possível, faça o agente produzir **Comandos/Intenções Declarativas** gravadas na *Outbox* ao fim do turno; ou
  2. Se a *tool* precisar executar mutação síncrona no meio do grafo, passe uma chave determinística `hash(entity_id + event_id + tool_name + step_index)` para que o serviço de destino seja idempotente.
