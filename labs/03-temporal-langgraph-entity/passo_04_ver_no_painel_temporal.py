#!/usr/bin/env python3
"""
=========================================================================================
PASSO 04 (LAB 03) — POPULANDO O PAINEL VISUAL DO TEMPORAL (`http://localhost:8088`)
=========================================================================================

POR QUE ESTE TESTE É IMPRESSIONANTE PARA UM ARQUITETO?
  Este script vai:
    1. Conectar no servidor do Temporal (`localhost:7233`);
    2. Criar 2 Agentes Virtuais ("Entity Workflows"):
         - `agente-pedido-101`: Recebe o pedido, roda a Activity da IA e ENTRA EM SONO PROFUNDO
           com um Timer Durável de 15 minutos (`TimerStarted`)!
         - `agente-pedido-202`: Recebe o pedido e logo em seguida recebe `PIX_PAGO`, encerrando
           seu ciclo de vida (`Completed`)!
    3. ENCERRAR ESTE SCRIPT PYTHON COMPLETAMENTE!

  E AÍ VEM A MÁGICA:
    Mesmo depois que este script Python TERMINAR (zero processos Python rodando na sua máquina!),
    abra `http://localhost:8088` no navegador:
    Você verá o `agente-pedido-101` VIVO (`Running`) lá dentro, com o cronômetro de 15 minutos
    batendo, provando visualmente que o estado operacional vive de forma durável no Temporal!

COMO EXECUTAR:
    uv run python labs/03-temporal-langgraph-entity/passo_04_ver_no_painel_temporal.py
"""

from __future__ import annotations

import asyncio
from datetime import datetime

from goal_entity_workflow import (
    AgentSignalEvent,
    GoalEntityWorkflow,
    GoalWorkflowState,
    run_agent_turn,
)
from temporalio.client import Client
from temporalio.common import WorkflowIDConflictPolicy
from temporalio.worker import Worker

TEMPORAL_ADDRESS = "localhost:7233"
TASK_QUEUE = "alwayson-goal-agents"


async def popular_painel_temporal() -> None:
    print("=" * 88)
    print("🌐 CONECTANDO AO TEMPORAL SERVER EM localhost:7233...")
    print("=" * 88)
    client: Client | None = None
    for tentativa in range(1, 20):
        try:
            client = await Client.connect(TEMPORAL_ADDRESS)
            await client.count_workflows()
            break
        except Exception:
            client = None
            print(f"   ⏳ Aguardando servidor Temporal finalizar criação do namespace 'default' ({tentativa}/20)...")
            await asyncio.sleep(2.0)
    if client is None:
        raise RuntimeError("Não foi possível conectar ao Temporal em localhost:7233")

    sufixo = datetime.now().strftime("%H%M%S")
    wf_id_dormindo = f"agente-pedido-101-{sufixo}"
    wf_id_concluido = f"agente-pedido-202-{sufixo}"

    # Subimos o Worker apenas durante alguns segundos para processar o turno inicial!
    async with Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[GoalEntityWorkflow],
        activities=[run_agent_turn],
    ):
        # -------------------------------------------------------------------------------
        # CASO 1: `agente-pedido-101` -> Vai processar o 1º turno e DORMIR por 24h no painel!
        # -------------------------------------------------------------------------------
        print(f"\n🚀 [1/2] Criando Ator Virtual '{wf_id_dormindo}' (vai ficar RUNNING / DORMINDO no painel)...")
        handle_101 = await client.start_workflow(
            GoalEntityWorkflow.run,
            GoalWorkflowState(goal_id="pedido:101"),
            id=wf_id_dormindo,
            task_queue=TASK_QUEUE,
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
        )
        await handle_101.signal(
            GoalEntityWorkflow.push_event,
            AgentSignalEvent(
                event_id="evt-101-1",
                event_type="GOAL_STAGE_CHANGED",
                payload={"new_stage": "IN_PROGRESS", "produto": "Monitor 4K - Aguardando Pix"},
            ),
        )

        # -------------------------------------------------------------------------------
        # CASO 2: `agente-pedido-202` -> Recebe criação + confirmação e CONCLUI (`Completed`)!
        # -------------------------------------------------------------------------------
        print(f"🚀 [2/2] Criando Ator Virtual '{wf_id_concluido}' (vai percorrer o ciclo e ficar COMPLETED)...")
        handle_202 = await client.start_workflow(
            GoalEntityWorkflow.run,
            GoalWorkflowState(goal_id="pedido:202"),
            id=wf_id_concluido,
            task_queue=TASK_QUEUE,
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
        )
        await handle_202.signal(
            GoalEntityWorkflow.push_event,
            AgentSignalEvent(
                event_id="evt-202-1",
                event_type="GOAL_STAGE_CHANGED",
                payload={"new_stage": "IN_PROGRESS", "produto": "Teclado Mecânico"},
            ),
        )
        await asyncio.sleep(1.5)
        await handle_202.signal(
            GoalEntityWorkflow.push_event,
            AgentSignalEvent(
                event_id="evt-202-2",
                event_type="GOAL_STAGE_CHANGED",
                payload={"new_stage": "COMPLETED", "status_pagamento": "PIX_APROVADO"},
            ),
        )

        # Aguarda o 202 concluir e o 101 registrar seu TimerStarted no servidor do Temporal
        await handle_202.result()
        await asyncio.sleep(1.5)

    print("\n" + "=" * 88)
    print("✅ PRONTO! O Worker Python foi DESLIGADO, mas os fluxos estão gravados no Temporal!")
    print("👉 Abra no seu navegador: http://localhost:8088")
    print(f"   - Veja '{wf_id_dormindo}' com status RUNNING (dormindo em TimerStarted com 0% de CPU!)")
    print(f"   - Veja '{wf_id_concluido}' com status COMPLETED (clique nele p/ ver a linha do tempo!)")
    print("=" * 88)


if __name__ == "__main__":
    asyncio.run(popular_painel_temporal())
