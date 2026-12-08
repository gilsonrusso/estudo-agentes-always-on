# 02. Oficina Prática: 4 Casos Reais de Decisão Arquitetural (Tiers 1, 2 e 3)

Este documento registra os **4 estudos de caso práticos** e os critérios de decisão de um Arquiteto de Software ao escolher entre **Tier 1 (Postgres-Native)**, **Tier 2 (Broker + Workers)** e **Tier 3 (Temporal Durable Execution)**, além de revisão crítica contra *over-engineering*.

---

## 🧭 A Bússola Rápida de 3 Perguntas

Antes de escolher qualquer ferramenta, responda:
1. **Quem precisa ouvir o evento inicial (*Fan-out* e Pico)?** Só o agente em volume normal (sem Broker) ou múltiplos microsserviços independentes / milhares de eventos por segundo (pede Broker — Tier 2)?
2. **Qual a duração e a ramificação da jornada?** Curta e direta (Postgres resolve) ou semanas/meses com aprovações humanas, compensações e painel de auditoria individual (pede Temporal — Tier 3)?
3. **Qual o tamanho do time que vai operar a infraestrutura?** Times enxutos devem começar pelo menor Tier que atende aos requisitos com segurança.

---

## Caso 1: SaaS de Agendamento para Clínicas Odontológicas
- **Contexto:** Equipe de 3 devs, stack FastAPI + PostgreSQL existente, ~170 consultas/dia. Agente confirma consulta 24h antes no WhatsApp, tira dúvidas, faz 1 lembrete em 12h e não pode cobrar consultas canceladas/remarcadas.
- **Decisão Correta:** **Tier 1 (Postgres-Native)**.
- **Por que vetar Kafka + Redis + Temporal aqui?** Volume baixíssimo e apenas 1 sistema consumidor. Adicionar 3 infraestruturas novas consumiria toda a capacidade operacional de uma equipe de 3 pessoas sem ganho real.
- **Escudo Crítico:** **Escudo 4 (`stage_generation` + Wakeup Gate)** — cancelar ou remarcar a consulta incrementa a geração, descartando *timers zumbis* antigos com custo zero de tokens.

---

## Caso 2: E-commerce Nacional em Pico de Black Friday
- **Contexto:** 4 times/microsserviços independentes (Checkout, Antifraude, ERP, Agente Pós-Venda), picos de **3.000 pedidos/segundo**, acompanhamento de entrega de 4 dias e clientes enviando 4 frases picadas em 3 segundos no WhatsApp.
- **Decisão Correta:** **Tier 2 (Broker: Kafka/RabbitMQ/SQS + Workers + PostgreSQL)**.
- **Lições Arquiteturais Chave:**
  1. **Por que o Broker entra:** Desacopla o Checkout dos outros 4 sistemas (*fan-out*) e absorve o pico de 3.000/seg sem travar vendas caso um consumidor fique lento.
  2. **Por que Memória e Timers continuam no PostgreSQL (e não na fila):** Filas são canos sequenciais, não fichários; elas não fazem leitura/atualização instantânea por chave com versão (`WHERE version = 3`) nem cancelam facilmente *timers* individuais no meio da fila.
  3. **Mensagens picadas do cliente:** Não são duplicatas de rede (logo a chave de idempotência deixa todas entrarem); resolve-se com **Particionamento/OCC por `pedido_id`** + **Batch Coalescing** (juntar as 4 frases pendentes num único turno do LLM).

---

## Caso 3: Fintech de Crédito Imobiliário (Jornada de 90 Dias)
- **Contexto:** 60.000 processos simultâneos durando 45 a 90 dias, leitura de 15 PDFs por IA, integração instável com Cartório/Serasa, pausa de 10 dias por aprovação humana de Gerente, estorno financeiro em caso de falha final e exigência de tela de auditoria imediata para Suporte e Banco Central.
- **Decisão Correta:** **Tier 3 (Temporal Entity Workflows + IA nas Activities + PostgreSQL)**.
- **Lições Arquiteturais Chave:**
  1. **Por que o Temporal entra:** Fazer orquestração de 90 dias, compensações (Saga), *retries* longos e painel visual na mão em SQL geraria enorme débito técnico.
  2. **Divisão sem Estado Duplo:** O **Temporal** controla a sequência dos acontecimentos (esperas, sinais, *timers* e *retries*), enquanto a **IA / LangGraph** executa apenas turnos curtos de análise e decisão dentro das *Activities*.
  3. **Histórico Longo:** Uso de *Guardrails* para limitar cobranças automáticas + **`Continue-As-New`** no Temporal para "virar a página do caderno" caso o cliente interaja centenas de vezes em 90 dias.

---

## Caso 4 (Review de Arquitetura): Software Jurídico B2B (2.000 Processos)
- **Proposta defeituosa analisada:** Consultor sugeriu Kafka + RabbitMQ + Temporal juntos para 300 eventos/dia; `BEGIN TRANSACTION` no Postgres aberto durante 45s de leitura de PDF no LLM; Lock no Redis de 15s (`SETNX EX 15`); e regras de limite de cobrança escritas apenas no prompt do ChatGPT.
- **Os 4 Vereditos do Arquiteto Revisor:**
  1. **Cortar Over-Engineering na Entrada:** Para 300 eventos/dia e time enxuto, Kafka + RabbitMQ são desperdício puro; **Tier 1 (Postgres-Native)** (ou no máximo Temporal isolado sem brokers externos se o painel de 12 meses for requisito de negócio) resolve com simplicidade.
  2. **Proibir Transação SQL Aberta Durante LLM:** Segurar conexão aberta por 45s esgota o *connection pool* e derruba o banco. Aplicar **Claim (1ms) -> Think fora do banco (45s) -> Commit (1ms)**.
  3. **Eliminar Lock com TTL Curto no Redis:** Um lock de 15s expira enquanto o LLM ainda está nos 45s de leitura! Usar **Escudo 3 (`version` / Optimistic Concurrency Control no banco)**.
  4. **Tirar Regras Críticas do Prompt:** Limite de *follow-ups* (**Escudo 2 — Guardrail em código**) e cancelamento por petição já protocolada (**Escudo 4 — `stage_generation`**) devem ser garantidos deterministicamente pelo código do Worker.
