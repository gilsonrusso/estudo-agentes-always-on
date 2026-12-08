"""
Lab 03 — Referência de Entity Workflow no Temporal para Agentes Always-On
Padrões demonstrados:
1. Signal Inbox por Entidade (Virtual Actor sem race conditions)
2. Durable Timer cancelável automaticamente quando novo evento chega (wait_condition + timeout)
3. Guardrail contra loops infinitos de follow-up
4. Continue-As-New para evitar crescimento infinito do Event History do Temporal
"""

from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

from temporalio import activity, workflow


@dataclass
class AgentSignalEvent:
    event_id: str
    event_type: str
    payload: dict[str, Any]


@dataclass
class GoalWorkflowState:
    goal_id: str
    current_stage: str = "PLANNING"
    stage_generation: int = 1
    followups_in_stage: int = 0
    pending_followup_seconds: int | None = None
    processed_events_since_continue: int = 0
    buffered_signals: list[AgentSignalEvent] = field(default_factory=list)


@dataclass
class AgentTurnInput:
    goal_id: str
    current_stage: str
    stage_generation: int
    trigger_type: str
    events: list[AgentSignalEvent]
    idempotency_key: str


@dataclass
class AgentTurnOutput:
    new_stage: str
    next_followup_seconds: int | None = None


@activity.defn
async def run_agent_turn(turn: AgentTurnInput) -> AgentTurnOutput:
    """
    Activity Stateless: aqui vive o grafo LangGraph / chamada ao LLM + escrita idempotente na Outbox.
    Se o provedor do LLM sofrer rate-limit (429), o Temporal aplica retry exponencial apenas nesta Activity!
    """
    activity.logger.info(
        f"Executando turno do agente para goal={turn.goal_id} trigger={turn.trigger_type} "
        f"idem={turn.idempotency_key}"
    )
    new_stage = turn.current_stage
    for evt in turn.events:
        if evt.event_type == "GOAL_STAGE_CHANGED":
            new_stage = str(evt.payload.get("new_stage", new_stage))

    next_delay = 24 * 3600 if new_stage == "IN_PROGRESS" else None
    return AgentTurnOutput(new_stage=new_stage, next_followup_seconds=next_delay)


@workflow.defn
class GoalEntityWorkflow:
    """Um ator persistente por objetivo: WorkflowId = f'goal-agent-{goal_id}'."""

    MAX_FOLLOWUPS_PER_STAGE = 3
    CONTINUE_AS_NEW_THRESHOLD = 200

    def __init__(self) -> None:
        self._inbox: deque[AgentSignalEvent] = deque()
        self._state: GoalWorkflowState | None = None

    @workflow.signal
    async def push_event(self, event: AgentSignalEvent) -> None:
        self._inbox.append(event)

    @workflow.run
    async def run(self, state: GoalWorkflowState) -> None:
        self._state = state
        for buffered in state.buffered_signals:
            self._inbox.append(buffered)
        state.buffered_signals.clear()

        while state.current_stage != "COMPLETED":
            timeout = (
                timedelta(seconds=state.pending_followup_seconds)
                if state.pending_followup_seconds
                else None
            )

            try:
                # Dorme com ZERO consumo de worker até chegar sinal OU o timer durável vencer!
                await workflow.wait_condition(lambda: len(self._inbox) > 0, timeout=timeout)
                trigger = "EXTERNAL_SIGNAL"
            except asyncio.TimeoutError:
                trigger = "DURABLE_TIMER_FIRED"

            batch: list[AgentSignalEvent] = []
            while self._inbox:
                batch.append(self._inbox.popleft())

            idem_key = f"{state.goal_id}:gen{state.stage_generation}:step{state.processed_events_since_continue}"
            result = await workflow.execute_activity(
                run_agent_turn,
                AgentTurnInput(
                    goal_id=state.goal_id,
                    current_stage=state.current_stage,
                    stage_generation=state.stage_generation,
                    trigger_type=trigger,
                    events=batch,
                    idempotency_key=idem_key,
                ),
                start_to_close_timeout=timedelta(minutes=2),
            )

            if result.new_stage != state.current_stage:
                state.current_stage = result.new_stage
                state.stage_generation += 1
                state.followups_in_stage = 0
            elif trigger == "DURABLE_TIMER_FIRED":
                state.followups_in_stage += 1

            if (
                result.next_followup_seconds
                and state.followups_in_stage < self.MAX_FOLLOWUPS_PER_STAGE
            ):
                state.pending_followup_seconds = result.next_followup_seconds
            else:
                state.pending_followup_seconds = None

            state.processed_events_since_continue += 1

            # Rotaciona histórico do Temporal para agentes que vivem por semanas/meses
            if state.processed_events_since_continue >= self.CONTINUE_AS_NEW_THRESHOLD:
                state.processed_events_since_continue = 0
                state.buffered_signals = list(self._inbox)
                workflow.continue_as_new(state)
