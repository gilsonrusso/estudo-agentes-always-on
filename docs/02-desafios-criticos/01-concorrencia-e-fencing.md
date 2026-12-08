# 01. Concorrência na Memória, Race Conditions e Fencing Tokens

Quando um agente é *always-on*, ele pode receber múltiplos estímulos quase simultâneos:
- O usuário manda duas mensagens seguidas no WhatsApp em 2 segundos;
- Um webhook externo (ex.: CI/CD concluiu no GitHub) chega exatamente no instante em que um *timer* de monitoramento vence.

Se dois *workers* carregarem o estado `v4` do mesmo agente simultaneamente, ambos raciocinarão sobre uma visão desatualizada e o último a salvar sobrescreverá silenciosamente o trabalho do primeiro (**Lost Update**).

---

## 1. Por que Locks com TTL no Redis (`SETNX`) são Perigosos com LLMs?

> [!CAUTION]
> **Anti-Pattern Clássico:** Usar `SET lock:agent:123 EX 30 NX` no Redis ao redor de uma execução de agente de IA sem *fencing token*.

Chamadas de LLM (especialmente modelos de raciocínio ou múltiplas *tool calls*) têm **latência de cauda longa (*fat-tail latency*)**: 95% terminam em 6s, mas 5% podem levar 65s.

Veja a falha clássica documentada por Martin Kleppmann:

```mermaid
sequenceDiagram
    participant W1 as Worker 1
    participant R as Redis Lock (TTL 30s)
    participant LLM as LLM API
    participant DB as Memória (Postgres)
    participant W2 as Worker 2

    W1->>R: Adquire lock (TTL=30s)
    W1->>DB: Lê Estado (versão 4)
    W1->>LLM: Chama raciocínio lento (leva 38s...)
    Note over R: t=30s: Lock expira!
    W2->>R: Adquire lock!
    W2->>DB: Lê Estado (versão 4)
    W2->>DB: Salva Estado (versão 5)
    LLM-->>W1: Responde em t=38s
    W1->>DB: Salva por cima (CORROMPE versão 5!)
```

---

## 2. As Três Soluções Sólidas de Engenharia

### Solução 1: Optimistic Concurrency Control (OCC) / Fencing Token no Banco (Essencial!)
Toda tabela de estado/memória do agente DEVE ter uma coluna `version BIGINT NOT NULL` (ou `fencing_token` monotônico). Ao gravar o novo estado ao fim do turno:

```sql
UPDATE alwayson_entity_state
SET state_json = $1,
    version = version + 1,
    updated_at = NOW()
WHERE entity_id = $2
  AND version = $3; -- versão lida no início do turno!
```

Se `rowcount == 0`, houve modificação concorrente: a transação inteira (incluindo Outbox e Timers gerados naquele turno!) faz `ROLLBACK` e o evento volta para reprocessamento com o estado fresco `v5`.

### Solução 2: Serialização por Entidade no Consumo da Fila (Prevenção)
Além do OCC como rede de segurança última, evitamos trabalho desperdiçado (gastar tokens à toa em dois workers simultâneos) serializando o consumo por `entity_id`:
- **No PostgreSQL:** `pg_try_advisory_xact_lock(hashtextextended(entity_id, 0))` combinado com `FOR UPDATE SKIP LOCKED` na tabela `alwayson_event_inbox`.
- **No Kafka / Redis Streams:** Particionamento por chave `entity_id` (garante que eventos da mesma entidade caiam sempre na mesma partição/consumidor).
- **No Temporal (Solução mais limpa em escala):** **Entity Workflow Pattern** (`WorkflowId = "goal-agent-42"`). O próprio Temporal garante que cada `WorkflowId` é *single-threaded* e enfileira novos `Signals` em ordem!

### Solução 3: Coalescing / Batch Drain de Eventos Rápidos
Quando o usuário digita 4 mensagens curtas em 5 segundos no chat ou chegam 10 webhooks seguidos:
- Em vez de rodar o agente 10 vezes seguidas, o *worker* drena **todos os eventos pendentes daquela `entity_id`** de uma só vez (`batch drain`) e entrega o lote consolidado em um único turno do agente!
