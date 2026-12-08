#!/usr/bin/env python3
"""
=========================================================================================
LAB 01 — MOTOR COMPLETO "ALWAYS-ON" COM AS 5 PROTEÇÕES DE PRODUÇÃO (COMENTADO PASSO A PASSO)
=========================================================================================

DICA DE ESTUDO:
  1º) Leia e rode primeiro `passo_00_ciclo_basico.py` para entender o ciclo das 4 gavetas
      (Inbox -> Worker/Agente -> Memória + Timer + Outbox -> Timer volta pra Inbox).
  2º) Depois venha para este arquivo (`run_lab01.py`), que pega exatamente aquele ciclo
      básico e adiciona as 5 blindagens obrigatórias para colocar isso em produção real:

      BLINDAGEM 1 — Deduplicação na Inbox (`idempotency_key`):
                    Impede que um webhook repetido acorde o agente duas vezes.
      BLINDAGEM 2 — Controle de Concorrência Otimista / Fencing (`version`):
                    Impede que dois workers sobrescrevam a memória um do outro.
      BLINDAGEM 3 — Wakeup Gate contra Timers Zumbis (`stage_generation`):
                    Se o objetivo já mudou de fase, timers antigos são descartados sem gastar tokens.
      BLINDAGEM 4 — Guardrails de Auto-Agendamento (`MAX_FOLLOWUPS_PER_STAGE` e `STAGE_TOKEN_BUDGET`):
                    Impede que o agente entre num loop infinito agendando timers eternamente.
      BLINDAGEM 5 — Transactional Outbox com chave de idempotência:
                    Garante que nenhuma mensagem externa se perca ou seja enviada duplicada.

Execução:
    python3 labs/01-core-loop-memoria-sqlite/run_lab01.py
"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any


class ConcurrencyConflictError(RuntimeError):
    """
    Exceção lançada quando dois workers tentam alterar o mesmo agente ao mesmo tempo.
    O primeiro vence; o segundo recebe este erro e faz ROLLBACK completo sem estragar nada.
    """


# =======================================================================================
# ESTRUTURAS DE DADOS (O QUE FICA NA MEMÓRIA DO AGENTE E O QUE ELE DECIDE)
# =======================================================================================
@dataclass(slots=True)
class GoalAgentMemory:
    """
    Representa a ficha completa ("prontuário") de um agente específico no banco.
    """

    entity_id: str                                         # Ex: "goal:42" (identidade única do agente)
    goal_stage: str = "PLANNING"                           # Etapa atual do objetivo (PLANNING, IN_PROGRESS, REVIEW...)
    stage_generation: int = 1                              # Contador que sobe +1 toda vez que a etapa muda!
                                                           # Serve para invalidar timers velhos da etapa anterior.
    tasks: dict[str, str] = field(default_factory=dict)    # Tarefas monitoradas e seus status (DONE, DOING, TODO)
    followups_in_stage: int = 0                            # Quantas vezes o agente já cobrou sozinho nesta etapa
    tokens_used_in_stage: int = 0                          # Quantos tokens o agente já gastou nesta etapa
    notes: list[str] = field(default_factory=list)         # Histórico resumido de ações tomadas pelo agente
    version: int = 0                                       # Número da versão no banco (0 = ainda não existe no banco).
                                                           # Usado no Optimistic Concurrency Control (OCC).


@dataclass(slots=True)
class AgentDecision:
    """
    O resultado puro do raciocínio do agente em UM turno.
    Repare: o agente NÃO grava no banco nem envia Slack; ele devolve este "formulário de intenções".
    """

    updated_stage: str
    stage_changed: bool
    updated_tasks: dict[str, str]
    note_to_append: str
    outbox_message: str | None = None
    followup_delay_seconds: int | None = None
    followup_reason: str | None = None
    simulated_tokens: int = 450


# =======================================================================================
# CAMADA 1: PERSISTÊNCIA ACID (AS 4 TABELAS COM BLINDAGEM DE PRODUÇÃO)
# =======================================================================================
class AlwaysOnSQLiteStore:
    """Gerencia Inbox, Memória, Timers e Outbox garantindo atomicidade (ACID)."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self.conn = sqlite3.connect(db_path)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            -- 1. EVENT INBOX: Porta de entrada única de qualquer estímulo.
            --    `idempotency_key UNIQUE` garante que se a internet oscilar e o webhook
            --    for reenviado 3 vezes, apenas o 1º entra; os outros 2 são ignorados!
            CREATE TABLE event_inbox (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                idempotency_key TEXT NOT NULL UNIQUE,
                entity_id TEXT NOT NULL,
                event_type TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                expected_generation INTEGER,           -- Preenchido quando o evento vem de um Timer!
                status TEXT NOT NULL DEFAULT 'PENDING',
                created_at TEXT NOT NULL
            );

            -- 2. AGENT MEMORY: Guarda o estado congelado enquanto o agente dorme.
            --    A coluna `version` sobe +1 a cada gravação para impedir sobrescrita concorrente.
            CREATE TABLE agent_memory (
                entity_id TEXT PRIMARY KEY,
                state_json TEXT NOT NULL,
                version INTEGER NOT NULL DEFAULT 1,
                updated_at TEXT NOT NULL
            );

            -- 3. AGENT TIMERS: Despertadores futuros agendados pelo próprio agente.
            --    Guarda `expected_generation` para sabermos em qual etapa esse timer nasceu.
            CREATE TABLE agent_timers (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                entity_id TEXT NOT NULL,
                expected_generation INTEGER NOT NULL,
                reason TEXT NOT NULL,
                fire_at TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'SCHEDULED'
            );

            -- 4. TRANSACTIONAL OUTBOX: Fila segura de saída para Slack / WhatsApp / E-mail.
            --    Gravada na MESMA transação da memória para evitar o bug de Dual-Write.
            CREATE TABLE transactional_outbox (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                idempotency_key TEXT NOT NULL UNIQUE,
                entity_id TEXT NOT NULL,
                channel TEXT NOT NULL,
                message TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'PENDING',
                sent_at TEXT
            );
            """
        )
        self.conn.commit()

    def enqueue_event(
        self,
        *,
        idempotency_key: str,
        entity_id: str,
        event_type: str,
        payload: dict[str, Any],
        expected_generation: int | None = None,
    ) -> bool:
        """
        Coloca um novo evento na Inbox.
        Usa `INSERT OR IGNORE`: se `idempotency_key` já existir na tabela,
        `cursor.rowcount` será 0 e retornamos `False` (evento duplicado descartado!).
        """
        cursor = self.conn.execute(
            """
            INSERT OR IGNORE INTO event_inbox
                (idempotency_key, entity_id, event_type, payload_json, expected_generation, created_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                idempotency_key,
                entity_id,
                event_type,
                json.dumps(payload),
                expected_generation,
                datetime.now(UTC).isoformat(),
            ),
        )
        self.conn.commit()
        return cursor.rowcount == 1

    def load_memory(self, entity_id: str) -> GoalAgentMemory:
        """
        Hidrata (descongela) a memória do agente a partir do banco.
        Se for a primeira vez desse `entity_id`, devolve memória zerada com `version = 0`.
        """
        row = self.conn.execute(
            "SELECT state_json, version FROM agent_memory WHERE entity_id = ?",
            (entity_id,),
        ).fetchone()
        if row is None:
            return GoalAgentMemory(entity_id=entity_id, version=0)
        data = json.loads(row["state_json"])
        data["version"] = row["version"]
        return GoalAgentMemory(**data)

    def commit_turn_atomically(
        self,
        *,
        inbox_event_id: int | None,
        memory: GoalAgentMemory,
        expected_version: int,
        outbox_entry: tuple[str, str, str] | None,
        timer_entry: tuple[int, str, datetime] | None,
        cancel_older_timers: bool = False,
    ) -> int:
        """
        O CORAÇÃO DA CONFIABILIDADE:
        Abre uma transação (`BEGIN IMMEDIATE`) e executa tudo como um bloco indivisível:
          Passo A: Atualiza `agent_memory` SOMENTE SE `version == expected_version` (Fencing/OCC).
          Passo B: Marca o evento da `event_inbox` como `PROCESSED`.
          Passo C: Se mudou de etapa, cancela timers antigos ainda agendados.
          Passo D: Insere novo timer em `agent_timers` (se houver).
          Passo E: Insere mensagem de saída em `transactional_outbox` (se houver).
          Passo F: `COMMIT`! Se qualquer linha falhar, `ROLLBACK` desfaz tudo!
        """
        now_iso = datetime.now(UTC).isoformat()
        new_version = expected_version + 1
        serializable = asdict(memory)
        serializable.pop("version", None)
        state_json = json.dumps(serializable, ensure_ascii=False)

        try:
            self.conn.execute("BEGIN IMMEDIATE")

            # PASSO A: Gravação protegida por Optimistic Concurrency Control (OCC)
            if expected_version == 0:
                try:
                    self.conn.execute(
                        """
                        INSERT INTO agent_memory (entity_id, state_json, version, updated_at)
                        VALUES (?, ?, 1, ?)
                        """,
                        (memory.entity_id, state_json, now_iso),
                    )
                except sqlite3.IntegrityError as exc:
                    raise ConcurrencyConflictError(
                        f"Conflito OCC ao criar '{memory.entity_id}': outro worker criou antes."
                    ) from exc
            else:
                # Olhe a cláusula `WHERE entity_id = ? AND version = ?`!
                # Se outro worker salvou antes de nós, `version` no banco já subiu para expected_version + 1,
                # então este UPDATE afeta 0 linhas (`cur.rowcount == 0`) e abortamos na hora!
                cur = self.conn.execute(
                    """
                    UPDATE agent_memory
                    SET state_json = ?, version = ?, updated_at = ?
                    WHERE entity_id = ? AND version = ?
                    """,
                    (state_json, new_version, now_iso, memory.entity_id, expected_version),
                )
                if cur.rowcount == 0:
                    raise ConcurrencyConflictError(
                        f"Conflito OCC em '{memory.entity_id}': version esperada={expected_version} já mudou no banco!"
                    )

            # PASSO B: Confirma leitura do evento na Inbox
            if inbox_event_id is not None:
                self.conn.execute(
                    "UPDATE event_inbox SET status = 'PROCESSED' WHERE id = ?",
                    (inbox_event_id,),
                )

            # PASSO C: Cancela preventivamente timers agendados de etapas passadas
            if cancel_older_timers:
                self.conn.execute(
                    """
                    UPDATE agent_timers
                    SET status = 'CANCELLED_STAGE_CHANGE'
                    WHERE entity_id = ? AND status = 'SCHEDULED' AND expected_generation < ?
                    """,
                    (memory.entity_id, memory.stage_generation),
                )

            # PASSO D: Agenda o próximo despertador futuro
            if timer_entry is not None:
                exp_gen, reason, fire_at = timer_entry
                self.conn.execute(
                    """
                    INSERT INTO agent_timers (entity_id, expected_generation, reason, fire_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (memory.entity_id, exp_gen, reason, fire_at.isoformat()),
                )

            # PASSO E: Registra intenção de envio na Outbox
            if outbox_entry is not None:
                idem_key, channel, message = outbox_entry
                self.conn.execute(
                    """
                    INSERT OR IGNORE INTO transactional_outbox
                        (idempotency_key, entity_id, channel, message)
                    VALUES (?, ?, ?, ?)
                    """,
                    (idem_key, memory.entity_id, channel, message),
                )

            self.conn.commit()
            memory.version = new_version
            return new_version
        except Exception:
            self.conn.rollback()
            raise


# =======================================================================================
# CAMADA 2: O CÉREBRO DO AGENTE (STATELESS — RECEBE CONTEXTO, DEVOLVE DECISÃO)
# =======================================================================================
class GoalMonitorAgent:
    """
    Núcleo cognitivo do agente.
    Em produção com IA, é aqui dentro que entra a chamada ao LangGraph / LLM.
    Por ser stateless (sem efeitos colaterais diretos), é trivial de testar!
    """

    def decide(
        self,
        memory: GoalAgentMemory,
        event_type: str,
        payload: dict[str, Any],
    ) -> AgentDecision:
        tasks = dict(memory.tasks)
        current_stage = memory.goal_stage

        # Quando chega mudança de etapa (ex: iniciou execução do objetivo)
        if event_type == "GOAL_STAGE_CHANGED":
            new_stage = str(payload["new_stage"])
            if "tasks" in payload:
                tasks.update(payload["tasks"])
            pending = [name for name, st in tasks.items() if st != "DONE"]

            # Se entrou em IN_PROGRESS e ainda há tarefas não concluídas, avisa e pede timer de 24h!
            if new_stage == "IN_PROGRESS" and pending:
                return AgentDecision(
                    updated_stage=new_stage,
                    stage_changed=(new_stage != current_stage),
                    updated_tasks=tasks,
                    note_to_append=f"Entrou em IN_PROGRESS; tarefas pendentes: {pending}",
                    outbox_message=(
                        f"[Goal Monitor] Objetivo em execução! Tarefas pendentes: {', '.join(pending)}. "
                        "Agendei um check automático para daqui a 24h."
                    ),
                    followup_delay_seconds=24 * 3600,
                    followup_reason="Verificar avanço das tarefas pendentes em IN_PROGRESS",
                )

            return AgentDecision(
                updated_stage=new_stage,
                stage_changed=(new_stage != current_stage),
                updated_tasks=tasks,
                note_to_append=f"Transição de etapa para {new_stage}.",
                outbox_message=f"[Goal Monitor] Objetivo avançou para '{new_stage}'. Checklist atualizado.",
            )

        # Quando o evento veio do próprio despertador que o agente havia agendado antes!
        if event_type == "FOLLOWUP_TIMER_FIRED":
            pending = [name for name, st in tasks.items() if st != "DONE"]
            return AgentDecision(
                updated_stage=current_stage,
                stage_changed=False,
                updated_tasks=tasks,
                note_to_append=f"Follow-up executado (#{memory.followups_in_stage + 1}). Pendentes: {pending}",
                outbox_message=(
                    f"[Follow-up Proativo #{memory.followups_in_stage + 1}] "
                    f"As tarefas {pending} continuam abertas na etapa {current_stage}. Posso ajudar a destravar?"
                ),
                # Repare que o agente SEMPRE pede mais um follow-up de 48h aqui...
                # Quem vai impedir que ele faça isso para sempre é o GUARDRAIL do Worker abaixo!
                followup_delay_seconds=48 * 3600,
                followup_reason="Rever bloqueios após lembrete proativo",
            )

        return AgentDecision(
            updated_stage=current_stage,
            stage_changed=False,
            updated_tasks=tasks,
            note_to_append=f"Evento '{event_type}' registrado.",
        )


# =======================================================================================
# CAMADA 3: O WORKER (ORQUESTRA WAKEUP GATE, AGENTE, GUARDRAILS E COMMIT ATÔMICO)
# =======================================================================================
class AlwaysOnWorker:
    """
    Consome eventos da Inbox aplicando travas determinísticas ANTES e DEPOIS do Agente:
      - ANTES do Agente (Wakeup Gate): descarta timers zumbis sem gastar tokens de LLM!
      - DEPOIS do Agente (Guardrails): bloqueia agendamentos infinitos acima do limite!
    """

    MAX_FOLLOWUPS_PER_STAGE = 2
    STAGE_TOKEN_BUDGET = 5_000

    def __init__(self, store: AlwaysOnSQLiteStore, agent: GoalMonitorAgent) -> None:
        self.store = store
        self.agent = agent

    def process_next_inbox_event(self, now: datetime) -> str:
        # 1. Pega o próximo evento pendente na fila de entrada
        row = self.store.conn.execute(
            "SELECT * FROM event_inbox WHERE status = 'PENDING' ORDER BY id ASC LIMIT 1"
        ).fetchone()
        if row is None:
            return "EMPTY"

        event_id: int = row["id"]
        entity_id: str = row["entity_id"]
        event_type: str = row["event_type"]
        expected_gen: int | None = row["expected_generation"]
        payload: dict[str, Any] = json.loads(row["payload_json"])

        # 2. Carrega a memória atual e anota qual era a `version` inicial
        memory = self.store.load_memory(entity_id)
        expected_version = memory.version

        # 3. WAKEUP GATE (Filtro ANTES de gastar LLM!):
        #    Se este evento veio de um Timer antigo (`expected_gen = 2`), mas o objetivo já avançou
        #    para outra etapa (`memory.stage_generation = 3`), ignoramos na hora com 0 tokens gastos!
        if expected_gen is not None and expected_gen != memory.stage_generation:
            self.store.conn.execute(
                "UPDATE event_inbox SET status = 'SKIPPED_STALE_GEN' WHERE id = ?",
                (event_id,),
            )
            self.store.conn.commit()
            return (
                f"SKIPPED_STALE (event_id={event_id}: timer gen={expected_gen} "
                f"!= current gen={memory.stage_generation} -> 0 tokens gastos!)"
            )

        # 4. Invoca o raciocínio do Agente
        decision = self.agent.decide(memory, event_type, payload)

        # 5. Atualiza contadores da memória conforme a decisão
        if decision.stage_changed:
            memory.goal_stage = decision.updated_stage
            memory.stage_generation += 1      # Nova etapa = nova geração (invalida timers velhos!)
            memory.followups_in_stage = 0     # Zera contador de cobranças para a nova etapa
            memory.tokens_used_in_stage = 0

        memory.tasks = decision.updated_tasks
        memory.tokens_used_in_stage += decision.simulated_tokens
        memory.notes.append(decision.note_to_append)

        if event_type == "FOLLOWUP_TIMER_FIRED":
            memory.followups_in_stage += 1

        # 6. GUARDRAILS DE LOOP E CUSTO (Filtro DEPOIS do Agente):
        #    Mesmo que o LLM peça outro timer, o código verifica se ainda há cota permitida!
        timer_entry: tuple[int, str, datetime] | None = None
        if decision.followup_delay_seconds and decision.followup_reason:
            if memory.followups_in_stage >= self.MAX_FOLLOWUPS_PER_STAGE:
                memory.notes.append(
                    "GUARDRAIL: Limite máximo de follow-ups atingido; entrando em modo PASSIVO até evento externo."
                )
            elif memory.tokens_used_in_stage >= self.STAGE_TOKEN_BUDGET:
                memory.notes.append("GUARDRAIL: Budget de tokens esgotado nesta etapa.")
            else:
                fire_at = now + timedelta(seconds=decision.followup_delay_seconds)
                timer_entry = (memory.stage_generation, decision.followup_reason, fire_at)

        outbox_entry: tuple[str, str, str] | None = None
        if decision.outbox_message:
            outbox_idem = f"outbox:evt:{event_id}"
            outbox_entry = (outbox_idem, "slack-notifications", decision.outbox_message)

        # 7. Grava tudo de forma atômica no banco e encerra o turno (agente volta a dormir!)
        new_ver = self.store.commit_turn_atomically(
            inbox_event_id=event_id,
            memory=memory,
            expected_version=expected_version,
            outbox_entry=outbox_entry,
            timer_entry=timer_entry,
            cancel_older_timers=decision.stage_changed,
        )
        return f"PROCESSED (event_id={event_id}, type={event_type}, new_version={new_ver}, gen={memory.stage_generation})"

    def promote_due_timers_to_inbox(self, simulated_now: datetime) -> int:
        """
        O Elo do Despertador:
        Varre `agent_timers` procurando alarmes cujo horário `fire_at` já chegou
        e os transforma em novos eventos `FOLLOWUP_TIMER_FIRED` na `event_inbox`!
        """
        rows = self.store.conn.execute(
            """
            SELECT * FROM agent_timers
            WHERE status = 'SCHEDULED' AND fire_at <= ?
            ORDER BY id ASC
            """,
            (simulated_now.isoformat(),),
        ).fetchall()

        promoted = 0
        for timer in rows:
            self.store.conn.execute(
                "UPDATE agent_timers SET status = 'FIRED' WHERE id = ?",
                (timer["id"],),
            )
            self.store.enqueue_event(
                idempotency_key=f"timer:fire:{timer['id']}",
                entity_id=timer["entity_id"],
                event_type="FOLLOWUP_TIMER_FIRED",
                payload={"reason": timer["reason"], "timer_id": timer["id"]},
                expected_generation=timer["expected_generation"],
            )
            promoted += 1
        self.store.conn.commit()
        return promoted


# =======================================================================================
# CAMADA 4: OUTBOX DISPATCHER (ENTREGA CONFIÁVEL E SEM DUPLICIDADE AO MUNDO EXTERNO)
# =======================================================================================
class OutboxDispatcher:
    """Lê mensagens `PENDING` da Outbox e envia ao destino garantindo idempotência."""

    def __init__(self, store: AlwaysOnSQLiteStore) -> None:
        self.store = store
        self.delivered_keys: set[str] = set()

    def flush(self) -> list[str]:
        rows = self.store.conn.execute(
            "SELECT * FROM transactional_outbox WHERE status = 'PENDING' ORDER BY id ASC"
        ).fetchall()
        sent_logs: list[str] = []
        for row in rows:
            key = row["idempotency_key"]
            if key not in self.delivered_keys:
                self.delivered_keys.add(key)
                sent_logs.append(f"[{row['channel']}] ({key}) -> {row['message']}")
            self.store.conn.execute(
                "UPDATE transactional_outbox SET status = 'SENT', sent_at = ? WHERE id = ?",
                (datetime.now(UTC).isoformat(), row["id"]),
            )
        self.store.conn.commit()
        return sent_logs


# =======================================================================================
# EXECUÇÃO DOS 5 CENÁRIOS DE PRODUÇÃO
# =======================================================================================
def run_simulation() -> None:
    print("=" * 88)
    print("LAB 01: SIMULAÇÃO DE ARQUITETURA ALWAYS-ON AGENT (GOAL MONITOR)")
    print("=" * 88)

    store = AlwaysOnSQLiteStore()
    agent = GoalMonitorAgent()
    worker = AlwaysOnWorker(store, agent)
    dispatcher = OutboxDispatcher(store)
    t0 = datetime(2026, 12, 5, 12, 0, tzinfo=UTC)

    # -------------------------------------------------------------------------
    # CENÁRIO 1: Fluxo Normal (Evento -> Worker -> Memória + Timer 24h + Outbox)
    # -------------------------------------------------------------------------
    print("\n[CENÁRIO 1] Objetivo entra em IN_PROGRESS com tarefas pendentes -> Agente acorda e agenda timer")
    inserted = store.enqueue_event(
        idempotency_key="webhook:evt:1001",
        entity_id="goal:42",
        event_type="GOAL_STAGE_CHANGED",
        payload={
            "new_stage": "IN_PROGRESS",
            "tasks": {"setup_infra": "DONE", "implement_api": "DOING", "e2e_tests": "TODO"},
        },
    )
    print(f"  Evento aceito na Inbox? {inserted}")
    print(f"  Worker -> {worker.process_next_inbox_event(t0)}")
    for msg in dispatcher.flush():
        print(f"  Outbox -> {msg}")

    # -------------------------------------------------------------------------
    # CENÁRIO 2: Rede reenvia exatamente o mesmo webhook (`webhook:evt:1001`)
    # -------------------------------------------------------------------------
    print("\n[CENÁRIO 2] Webhook duplicado de rede (mesma idempotency_key) -> Deduplicação na Inbox")
    dup = store.enqueue_event(
        idempotency_key="webhook:evt:1001",
        entity_id="goal:42",
        event_type="GOAL_STAGE_CHANGED",
        payload={"new_stage": "IN_PROGRESS"},
    )
    print(f"  Webhook repetido aceito? {dup} (Agente permaneceu dormindo, 0 tokens gastos!)")

    # -------------------------------------------------------------------------
    # CENÁRIO 3: Dois workers leem `version=1` ao mesmo tempo e tentam salvar!
    # -------------------------------------------------------------------------
    print("\n[CENÁRIO 3] Race Condition: Dois workers leem version=1 simultaneamente (Teste de OCC/Fencing)")
    snap_worker_a = store.load_memory("goal:42")
    snap_worker_b = store.load_memory("goal:42")
    snap_worker_a.notes.append("Atualização concorrente legítima do Worker A")
    store.commit_turn_atomically(
        inbox_event_id=None,
        memory=snap_worker_a,
        expected_version=snap_worker_a.version,
        outbox_entry=None,
        timer_entry=None,
    )
    print(f"  Worker A comitou com sucesso -> nova version={snap_worker_a.version}")
    try:
        snap_worker_b.notes.append("Escrita atrasada do Worker B (deve falhar!)")
        store.commit_turn_atomically(
            inbox_event_id=None,
            memory=snap_worker_b,
            expected_version=snap_worker_b.version,
            outbox_entry=("outbox:ghost", "slack-notifications", "Mensagem fantasma bloqueada"),
            timer_entry=None,
        )
    except ConcurrencyConflictError as err:
        print(f"  Worker B bloqueado com segurança pelo Fencing/OCC -> {err}")

    # -------------------------------------------------------------------------
    # CENÁRIO 4: O tempo passa (+25h e +74h); o Guardrail corta o 3º agendamento!
    # -------------------------------------------------------------------------
    print("\n[CENÁRIO 4] Guardrail de Follow-ups: Avançando relógio +25h e +74h sem resposta externa")
    t_25h = t0 + timedelta(hours=25)
    print(f"  Timers promovidos em +25h: {worker.promote_due_timers_to_inbox(t_25h)}")
    print(f"  Worker -> {worker.process_next_inbox_event(t_25h)}")

    t_74h = t_25h + timedelta(hours=49)
    print(f"  Timers promovidos em +74h: {worker.promote_due_timers_to_inbox(t_74h)}")
    print(f"  Worker -> {worker.process_next_inbox_event(t_74h)}")
    for msg in dispatcher.flush():
        print(f"  Outbox -> {msg}")

    after_guardrail_timers = store.conn.execute(
        "SELECT COUNT(*) AS cnt FROM agent_timers WHERE status = 'SCHEDULED'"
    ).fetchone()["cnt"]
    print(f"  Timers futuros agendados após atingir limite ({worker.MAX_FOLLOWUPS_PER_STAGE}): {after_guardrail_timers}")

    # -------------------------------------------------------------------------
    # CENÁRIO 5: Objetivo avança para REVIEW (gen sobe p/ 3) e chega timer velho (gen=2)
    # -------------------------------------------------------------------------
    print("\n[CENÁRIO 5] Invalidação de Timer Zumbi (Stale Generation): Objetivo avança para REVIEW")
    old_gen = store.load_memory("goal:42").stage_generation
    store.enqueue_event(
        idempotency_key="webhook:evt:2000-transition",
        entity_id="goal:42",
        event_type="GOAL_STAGE_CHANGED",
        payload={
            "new_stage": "REVIEW",
            "tasks": {"setup_infra": "DONE", "implement_api": "DONE", "e2e_tests": "DONE"},
        },
    )
    store.enqueue_event(
        idempotency_key="timer:zombie:999",
        entity_id="goal:42",
        event_type="FOLLOWUP_TIMER_FIRED",
        payload={"reason": "Timer atrasado da etapa IN_PROGRESS"},
        expected_generation=old_gen,
    )
    print(f"  1) Processando transição REVIEW -> {worker.process_next_inbox_event(t_74h)}")
    print(f"  2) Processando timer atrasado antigo -> {worker.process_next_inbox_event(t_74h)}")
    for msg in dispatcher.flush():
        print(f"  Outbox -> {msg}")

    # -------------------------------------------------------------------------
    final_mem = store.load_memory("goal:42")
    print("\n" + "=" * 88)
    print("ESTADO FINAL AUDITADO DA ENTIDADE 'goal:42'")
    print("=" * 88)
    print(f"  Etapa atual       : {final_mem.goal_stage} (stage_generation={final_mem.stage_generation})")
    print(f"  Versão OCC        : {final_mem.version}")
    print(f"  Tarefas           : {final_mem.tasks}")
    print("  Notas de Auditoria:")
    for note in final_mem.notes:
        print(f"    - {note}")


if __name__ == "__main__":
    run_simulation()
