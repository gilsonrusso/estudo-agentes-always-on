# 02. Memória do Agente vs. Execução Durável (E a Armadilha do Estado Duplo)

Um dos erros mais comuns ao desenhar agentes *always-on* é confundir **persistência de memória do agente** (ex.: Checkpointer do LangGraph) com **execução durável de processos** (ex.: Workflows do Temporal, Restate ou Trigger.dev).

Eles resolvem problemas em camadas distintas — e quando combinados sem critério, podem criar a **Armadilha do Estado Duplo (*Dual-State Trap*)**.

---

## 1. Diferença Estrutural entre as Duas Camadas

| Dimensão | Memória do Agente (*Semantic & Graph State*) | Execução Durável (*Operational Execution State*) |
| :--- | :--- | :--- |
| **Pergunta central** | *"O que o agente sabe, qual seu objetivo e o que já conversou?"* | *"Qual atividade falhou, quanto falta no timer de 48h e qual sinal chegou?"* |
| **Unidade de registro** | Mensagens, resumos episódicos, artefatos, fatos extraídos (`pgvector`) e nós do grafo cognitivo. | Event History determinístico (`ActivityScheduled`, `ActivityCompleted`, `TimerStarted`, `SignalReceived`). |
| **Mecanismo de retomada** | Carrega o último snapshot/checkpoint (`thread_id`) e passa ao prompt do LLM. | **Deterministic Replay** do código de orquestração sem reexecutar *Activities* já concluídas. |
| **Horizonte típico** | Turnos conversacionais, memória de longo prazo entre sessões e *Human-in-the-Loop*. | Segundos a meses de coordenação confiável com *retries*, *timeouts*, compensações (Saga) e *timers*. |
| **Ferramentas** | LangGraph Checkpointer (`PostgresSaver`), Mem0, Zep, tabelas de estado em Postgres. | Temporal, Restate, Cloudflare Durable Objects, Trigger.dev, Inngest, DBOS. |

---

## 2. A Armadilha do Estado Duplo (*Dual-State Trap*)

> [!WARNING]
> Se você colocar um grafo complexo do LangGraph com seu próprio Checkpointer **dentro** de um Workflow do Temporal sem definir claramente a fronteira de responsabilidade, você terá **duas máquinas de estado concorrentes**.

### Como o bug acontece na prática:
1. Uma *Activity* do Temporal chama `graph.ainvoke(input, config={"thread_id": "goal-42"})`.
2. O LangGraph executa 3 *tools*:
   - Tool 1: consulta API externa (OK, salva checkpoint 1)
   - Tool 2: cria um card no Jira / envia mensagem (OK, salva checkpoint 2 — **efeito colateral externo!**)
   - Tool 3: chama LLM e recebe `TimeoutError` da API.
3. A *Activity* do Temporal falha e o Temporal agenda *retry* automático após 5 segundos.
4. No *retry*, se você passar novamente `input` inicial para `graph.ainvoke(input, ...)` em vez de retomar do checkpoint pendente (`None`), o LangGraph **duplica mensagens no histórico** e pode chamar a Tool 2 novamente!

---

## 3. Três Formas Limpas de Separar Responsabilidades

```mermaid
flowchart TD
    subgraph P1["Padrão A: LangGraph Puro + Postgres (Sem Temporal)"]
        A1["Inbox / Timers em SQL"] --> A2["Worker Hidrata LangGraph Checkpoint"]
        A2 --> A3["LangGraph gerencia Nós, HITL e Estado"]
    end

    subgraph P2["Padrão B: Temporal como Actor + Turno Agêntico Atômico"]
        B1["Temporal Entity Workflow<br/>(Signals, Timers, Ciclo de Vida)"] --> B2["Activity: run_agent_turn()"]
        B2 --> B3["Agente Roda 1 Turno Curto<br/>Tools usam Idempotency Key"]
    end

    subgraph P3["Padrão C: Temporal Orquestrando Passos Explícitos"]
        C1["Temporal Workflow"] --> C2["Activity 1: Pre-check & Context"]
        C2 --> C3["Activity 2: LLM Decide Action"]
        C3 --> C4["Activity 3: Execute Tool Side-Effect"]
    end
```

### Regra de Bolso para Decisão
- **Use Padrão A (Postgres + LangGraph)** quando o volume é moderado, sua equipe já domina PostgreSQL/Python e você quer baixa complexidade operacional.
- **Use Padrão B (Temporal Entity Workflow + Turno Curto do Agente)** quando precisa de *timers* de dias/semanas em alta escala, garantias rígidas de ator único por entidade (`SignalWithStart`) e observabilidade nativa de cada instância viva. Nesse caso:
  - **Temporal** é dono de: *Inbox (Signals)*, *Timers (`workflow.wait_condition`)*, *Retries de Infra* e *Ciclo de Vida*.
  - **Postgres / Memória** é dono de: *Histórico semântico compacto*, *Fatos* e *Outbox/Idempotência de tools*.
- **Use Padrão C** quando o fluxo exige compensações formais (Saga) e cada chamada de ferramenta deve ser uma *Activity* auditável individualmente.
