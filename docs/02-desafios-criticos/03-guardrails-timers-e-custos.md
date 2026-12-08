# 03. Guardrails de Timers, Invalidação de Estado Obsoleto e Controle de Custos

Dar a um agente de IA uma ferramenta `schedule_followup(delay_seconds, reason)` cria proatividade genuína, mas introduz três riscos operacionais graves em produção se não houver *guardrails* determinísticos no runtime:

1. **Auto-Loop Infinito (*Runaway Self-Scheduling*):** O agente agenda um *check* para daqui a 5 minutos, acorda, acha que ainda falta algo, agenda outro para 5 minutos, queimando milhares de dólares em tokens durante a madrugada.
2. **Síndrome do Agente Inconveniente (*Nagging Agent*):** O agente envia lembretes repetitivos ao usuário sem que nada novo tenha acontecido.
3. **Timers Zumbis / Obsoletos (*Stale Timers*):** O agente agenda um *timer* para cobrar a etapa `IN_PROGRESS` em 24h, mas o usuário conclui todas as tarefas em 2h e avança para `REVIEW`. Após 24h, o *timer* antigo dispara e cobra uma etapa que já passou!

---

## 1. Solução para Timers Zumbis: `stage_generation` (Epoch Token)

Nunca crie um *timer* apenas com `entity_id`. Associe cada *timer* à **geração da etapa/objetivo** (`stage_generation`) vigente no momento em que foi criado:

```mermaid
sequenceDiagram
    participant AG as Agente (Etapa IN_PROGRESS, gen=2)
    participant TM as Tabela de Timers
    participant USR as Evento Externo / Usuário
    participant WK as Worker (24h depois)

    AG->>TM: Cria Timer (entity="goal:42", expected_gen=2, fire_at=+24h)
    Note over USR: 2h depois: Tarefas concluídas!<br/>Objetivo avança para REVIEW (gen passa para 3)
    USR->>TM: Opcional: Cancela timers pendentes de gen < 3
    TM->>WK: Caso já esteja na Inbox: entrega Timer(expected_gen=2)
    WK->>WK: Compara expected_gen (2) != current_gen (3)
    Note over WK: Descarta como STALE sem chamar LLM!
```

Essa dupla proteção (cancelamento ativo na mudança de contexto + checagem de `expected_generation` no despertar) elimina 100% das notificações fora de hora.

---

## 2. Wakeup Gate: Filtro Determinístico Antes do LLM

Em arquiteturas maduras de agentes *always-on*, **despertar o worker NÃO significa chamar o LLM imediatamente**. Existe um *Wakeup Gate* em código puro (custo zero):

1. **Verificação de Geração:** `timer.expected_generation == memory.stage_generation`? Se não, descarta.
2. **Verificação de Cooldown:** Faz menos de `min_notification_interval` desde o último contato proativo sem resposta do usuário? Se sim, adia ou ignora.
3. **Verificação de Mudança Relevante:** Se o gatilho foi um webhook de telemetria ou atualização, houve variação relevante (ex.: métrica cruzou limiar ou status de tarefa mudou)? Se nada material mudou, apenas atualiza metadados sem invocar o grafo completo.

---

## 3. Quatro Travas Obrigatórias na Tool `schedule_followup`

O *schema* da ferramenta exposta ao LLM jamais deve aceitar intervalos arbitrários sem validação no código do runtime:

| Guardrail | Regra no Runtime (Fora do Prompt!) | Exemplo Prático |
| :--- | :--- | :--- |
| **Piso Mínimo (`min_delay`)** | Impede agendamentos de segundos/minutos em fluxos assíncronos. | `delay >= 15 minutos` para incidentes; `delay >= 24 horas` para *onboarding*. |
| **Cota por Etapa (`max_followups_per_stage`)** | Limita quantos despertares autônomos o agente pode fazer sem interação externa. | Máximo de `3 follow-ups` por etapa; após o 3º, entra em modo `PASSIVE_UNTIL_EXTERNAL_EVENT`. |
| **Backoff Progressivo** | Cada *follow-up* sem resposta dobra o intervalo mínimo. | 1º check em 24h -> 2º em 48h -> 3º em 96h -> silêncio. |
| **Orçamento de Tokens (`token_budget`)** | Teto acumulado de tokens por objetivo/etapa. | Se `tokens_used_in_stage >= 50_000`, bloqueia execuções proativas e emite alerta operacional. |
