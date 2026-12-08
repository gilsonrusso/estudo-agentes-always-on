# Lab 03 (Etapa 4): Execução Durável Industrial com Temporal + Web UI

Quando a escala exige dezenas de milhares de agentes persistentes com *timers* de semanas/meses e visibilidade operacional individual na UI, o padrão **Entity Workflow** do **Temporal** substitui simultaneamente:
- A fila particionada por entidade (via `Signals` em um `WorkflowId = f"agente-pedido-{id}"`);
- Os *locks* distribuídos (todo Workflow do Temporal é estritamente *single-threaded* por `WorkflowId`);
- O *poller* de *timers* (via `workflow.wait_condition(..., timeout=...)` durável).

## Arquivos deste Lab
- [goal_entity_workflow.py](file:///home/gilson-russo/development/personal/estudo-agentes-always-on/labs/03-temporal-langgraph-entity/goal_entity_workflow.py) — Definição do *Entity Workflow* e da *Activity* (`run_agent_turn`) evitando a Armadilha do Estado Duplo.
- [passo_04_ver_no_painel_temporal.py](file:///home/gilson-russo/development/personal/estudo-agentes-always-on/labs/03-temporal-langgraph-entity/passo_04_ver_no_painel_temporal.py) — Cria 2 agentes reais no Temporal (`agente-pedido-101` dormindo em *Timer Durável* e `agente-pedido-202` concluído) para inspecionar visualmente na Web UI.

## Subindo e Inspecionando no Navegador

```bash
cd /home/gilson-russo/development/personal/estudo-agentes-always-on
docker compose up -d temporal temporal-ui
uv run python labs/03-temporal-langgraph-entity/passo_04_ver_no_painel_temporal.py
```

Depois abra **http://localhost:8088** no navegador!
