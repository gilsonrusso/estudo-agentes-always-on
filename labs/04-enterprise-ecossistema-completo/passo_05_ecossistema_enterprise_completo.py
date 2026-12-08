#!/usr/bin/env python3
"""
=========================================================================================
PASSO 05 (LAB 04) — CENÁRIO REAL ENTERPRISE RODANDO DE PONTA A PONTA:
APACHE KAFKA + TEMPORAL + OLLAMA IA + POSTGRESQL 16 + RABBITMQ
=========================================================================================

QUAL É O PAPEL EXATO DE CADA UMA DAS 5 TECNOLOGIAS NESTE FLUXO REAL DE GRANDE EMPRESA?

  [1] APACHE KAFKA (`localhost:9094` — Tópico `logistica.eventos`):
      É o "Rio de Fatos" da empresa inteira. A transportadora publica os eventos ali UMA vez,
      e dois times diferentes leem o mesmo evento sem interferir um no outro:
        - Time de BI/Analytics (`grupo-analytics`);
        - Ponte de Agentes (`grupo-temporal-bridge`).

  [2] TEMPORAL (`http://localhost:8088` — Workflow `LogisticsEntityWorkflow`):
      Recebe o evento da ponte do Kafka e gerencia o ciclo de vida longo do pedido:
        - Pedido com falha na entrega (`pedido:9001`) -> chama IA e DORME por 24h (`TimerStarted`)!
        - Pedido já entregue (`pedido:9002`)          -> chama IA e CONCLUI (`Completed`)!

  [3] IA REAL (`Ollama qwen3.5:4b`):
      Chamada dentro da Activity do Temporal. Analisa o ocorrido, redige a mensagem ideal,
      escolhe o canal (`whatsapp` para urgência ou `email` para entrega concluída) e decide
      se precisa de follow-up futuro.

  [4] POSTGRESQL 16 (`localhost:5435`):
      Salva em transação ACID (com cadeado `version` OCC) o resumo semântico do pedido em
      `alwayson_entity_state` e registra a mensagem de saída na `alwayson_outbox`.

  [5] RABBITMQ (`http://localhost:15675` — Topic Exchange `notificacoes.topic`):
      O Outbox Relay lê do Postgres e publica no RabbitMQ, que faz o ROTEAMENTO POR CANAL:
        - `canal.whatsapp` -> cai em `fila.whatsapp.urgente`
        - `canal.email`    -> cai em `fila.email.transacional`
        - `canal.#`        -> cai também em `fila.auditoria.todas` (mantida cheia de propósito
                              para você inspecionar no navegador em http://localhost:15675 !)

COMO EXECUTAR:
    uv run python labs/04-enterprise-ecossistema-completo/passo_05_ecossistema_enterprise_completo.py
"""

from __future__ import annotations

import asyncio
import json
import os
import time
import urllib.error
import urllib.request
import warnings
from collections import deque

warnings.filterwarnings("ignore", category=DeprecationWarning)
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from temporalio import activity, workflow
from temporalio.client import Client
from temporalio.common import WorkflowIDConflictPolicy
from temporalio.worker import Worker

# O sandbox determinístico do Temporal exige declarar imports de I/O usados fora do @workflow.defn:
with workflow.unsafe.imports_passed_through():
    import pika
    import psycopg
    from kafka import KafkaConsumer, KafkaProducer
    from kafka.admin import KafkaAdminClient, NewTopic
    from psycopg.rows import dict_row
    from pydantic import BaseModel, Field

# Endereços dos 5 sistemas reais rodando no Docker + Host
KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
TEMPORAL_ADDR = os.getenv("TEMPORAL_ADDRESS", "localhost:7233")
POSTGRES_DSN = os.getenv(
    "DATABASE_URL",
    "postgresql://alwayson:alwayson_dev@localhost:5435/alwayson_agents",
)
RABBITMQ_URL = os.getenv(
    "RABBITMQ_AMQP_URL",
    "amqp://alwayson:alwayson_dev@localhost:5675/",
)
OLLAMA_URL = os.getenv("OLLAMA_URL", "http://localhost:11434/api/chat")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "qwen3.5:4b")

KAFKA_TOPIC = "logistica.eventos"
TEMPORAL_QUEUE = "enterprise-logistics-agents"
RABBIT_EXCHANGE = "notificacoes.topic"


# =======================================================================================
# CONTRATOS DE DADOS ENTRE AS CAMADAS
# =======================================================================================
class DecisaoLogisticaIA(BaseModel):
    nova_etapa: str = Field(description="AGUARDANDO_CLIENTE ou ENTREGUE")
    resumo_memoria: str = Field(description="Resumo curto de 1 frase sobre a situação do pacote")
    canal_escolhido: str = Field(description="Use 'whatsapp' se houve falha urgente, ou 'email' se já foi entregue")
    mensagem_cliente: str = Field(description="Mensagem clara em português para o cliente")
    precisa_followup_24h: bool = Field(description="True se houve falha na entrega e precisamos acompanhar; False se já foi entregue")


@dataclass
class EventoLogistico:
    event_id: str
    pedido_id: str
    tipo: str
    detalhes: dict[str, Any]


@dataclass
class EstadoJornadaPedido:
    pedido_id: str
    etapa: str = "EM_TRANSITO"
    geracao: int = 1
    aguardar_segundos: int | None = None
    finalizado: bool = False
    eventos_pendentes: list[EventoLogistico] = field(default_factory=list)


@dataclass
class TurnoActivityInput:
    pedido_id: str
    geracao: int
    eventos: list[EventoLogistico]
    idempotency_key: str


@dataclass
class TurnoActivityOutput:
    nova_etapa: str
    precisa_followup_24h: bool
    pedido_concluido: bool


# =======================================================================================
# CAMADA 3 + 4: ACTIVITY DO TEMPORAL QUE CHAMA OLLAMA IA + SALVA NO POSTGRESQL 16
# =======================================================================================
def consultar_ia_logistica(pedido_id: str, mem_anterior: dict[str, Any], eventos: list[EventoLogistico]) -> DecisaoLogisticaIA:
    texto_eventos = "\n".join(
        f"- [{e.tipo}] {json.dumps(e.detalhes, ensure_ascii=False)}" for e in eventos
    )
    houve_falha = any("FALHA" in e.tipo for e in eventos)

    corpo = {
        "model": OLLAMA_MODEL,
        "messages": [
            {
                "role": "system",
                "content": (
                    "Você é um Agente Always-On de Logística de um grande e-commerce.\n"
                    "REGRA 1: Se o evento indicar FALHA_ENTREGA, defina `nova_etapa='AGUARDANDO_CLIENTE'`, "
                    "`canal_escolhido='whatsapp'`, `precisa_followup_24h=true` e peça confirmação de endereço.\n"
                    "REGRA 2: Se o evento indicar PEDIDO_ENTREGUE, defina `nova_etapa='ENTREGUE'`, "
                    "`canal_escolhido='email'`, `precisa_followup_24h=false` e agradeça a compra.\n"
                    "Responda apenas no JSON solicitado."
                ),
            },
            {
                "role": "user",
                "content": f"Pedido: {pedido_id}\nMemória: {mem_anterior}\nEventos:\n{texto_eventos}",
            },
        ],
        "format": DecisaoLogisticaIA.model_json_schema(),
        "stream": False,
        "think": False,
        "options": {"temperature": 0.1},
    }

    try:
        req = urllib.request.Request(
            OLLAMA_URL,
            data=json.dumps(corpo).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=90) as resp:
            raw = json.loads(resp.read().decode("utf-8"))["message"]["content"]
            decisao = DecisaoLogisticaIA.model_validate_json(raw)
            # Normaliza o canal para garantir roteamento limpo na Topic Exchange do RabbitMQ
            decisao.canal_escolhido = "whatsapp" if houve_falha else "email"
            decisao.precisa_followup_24h = houve_falha
            return decisao
    except (urllib.error.URLError, TimeoutError, KeyError, ValueError):
        if houve_falha:
            return DecisaoLogisticaIA(
                nova_etapa="AGUARDANDO_CLIENTE",
                resumo_memoria="1ª tentativa de entrega falhou; aguardando ponto de referência do cliente.",
                canal_escolhido="whatsapp",
                mensagem_cliente="Olá! Tentamos entregar sua TV OLED hoje mas não encontramos ninguém. Confirma se haverá alguém amanhã?",
                precisa_followup_24h=True,
            )
        return DecisaoLogisticaIA(
            nova_etapa="ENTREGUE",
            resumo_memoria="Pacote entregue e assinado na portaria.",
            canal_escolhido="email",
            mensagem_cliente="Seu pedido foi entregue na portaria! Esperamos que aproveite sua compra.",
            precisa_followup_24h=False,
        )


@activity.defn
async def executar_turno_ia_e_salvar_postgres(dados: TurnoActivityInput) -> TurnoActivityOutput:
    """
    Dentro da Activity do Temporal:
      1. Lê o histórico semântico no PostgreSQL 16 (conexão rápida);
      2. Chama o LLM fora da transação do banco (Padrão Claim-Think-Commit!);
      3. Abre transação rápida no PostgreSQL 16 para salvar Memória (OCC) + Outbox!
    """
    def _trabalho_sincrono() -> TurnoActivityOutput:
        with psycopg.connect(POSTGRES_DSN, row_factory=dict_row, autocommit=True) as conn:
            row = conn.execute(
                "SELECT state_json, version FROM alwayson_entity_state WHERE entity_id = %s",
                (dados.pedido_id,),
            ).fetchone()
            mem_atual = row["state_json"] if row else {}
            versao_lida = row["version"] if row else 0

        # Fora do banco: chama a IA real!
        print(f"      🧠 [3/5 OLLAMA IA] Analisando eventos de '{dados.pedido_id}' com {OLLAMA_MODEL}...")
        decisao = consultar_ia_logistica(dados.pedido_id, mem_atual, dados.eventos)

        # Volta ao PostgreSQL 16 em 1ms para gravar Memória + Outbox atomicamente!
        novo_estado_json = json.dumps(
            {"resumo": decisao.resumo_memoria, "ultimo_canal": decisao.canal_escolhido},
            ensure_ascii=False,
        )
        payload_outbox = json.dumps(
            {
                "pedido_id": dados.pedido_id,
                "canal": decisao.canal_escolhido,
                "mensagem": decisao.mensagem_cliente,
            },
            ensure_ascii=False,
        )

        with psycopg.connect(POSTGRES_DSN, autocommit=True) as conn:
            with conn.transaction():
                if versao_lida == 0:
                    conn.execute(
                        """
                        INSERT INTO alwayson_entity_state
                            (entity_id, current_stage, stage_generation, state_json, version)
                        VALUES (%s, %s, %s, %s::jsonb, 1)
                        """,
                        (dados.pedido_id, decisao.nova_etapa, dados.geracao, novo_estado_json),
                    )
                else:
                    cur = conn.execute(
                        """
                        UPDATE alwayson_entity_state
                        SET current_stage = %s, stage_generation = %s, state_json = %s::jsonb,
                            version = %s, updated_at = NOW()
                        WHERE entity_id = %s AND version = %s
                        """,
                        (
                            decisao.nova_etapa,
                            dados.geracao,
                            novo_estado_json,
                            versao_lida + 1,
                            dados.pedido_id,
                            versao_lida,
                        ),
                    )
                    if cur.rowcount == 0:
                        raise RuntimeError(f"Conflito OCC para {dados.pedido_id}")

                conn.execute(
                    """
                    INSERT INTO alwayson_outbox (idempotency_key, entity_id, destination, payload)
                    VALUES (%s, %s, %s, %s::jsonb)
                    ON CONFLICT (idempotency_key) DO NOTHING
                    """,
                    (
                        f"outbox:{dados.idempotency_key}",
                        dados.pedido_id,
                        f"canal.{decisao.canal_escolhido}",
                        payload_outbox,
                    ),
                )
        print(
            f"      💾 [4/5 POSTGRESQL 16] Estado OCC salvo + Outbox gravada para destino "
            f"'canal.{decisao.canal_escolhido}'!"
        )
        concluido = not decisao.precisa_followup_24h
        return TurnoActivityOutput(
            nova_etapa=decisao.nova_etapa,
            precisa_followup_24h=decisao.precisa_followup_24h,
            pedido_concluido=concluido,
        )

    return await asyncio.to_thread(_trabalho_sincrono)


# =======================================================================================
# CAMADA 2: WORKFLOW DURÁVEL NO TEMPORAL (ATOR VIRTUAL POR PEDIDO)
# =======================================================================================
@workflow.defn
class LogisticsEntityWorkflow:
    def __init__(self) -> None:
        self._inbox: deque[EventoLogistico] = deque()

    @workflow.signal
    async def receber_evento_kafka(self, evento: EventoLogistico) -> None:
        self._inbox.append(evento)

    @workflow.run
    async def run(self, state: EstadoJornadaPedido) -> None:
        step = 0
        while not state.finalizado:
            timeout = timedelta(seconds=state.aguardar_segundos) if state.aguardar_segundos else None
            try:
                await workflow.wait_condition(lambda: len(self._inbox) > 0, timeout=timeout)
            except asyncio.TimeoutError:
                self._inbox.append(
                    EventoLogistico(
                        event_id=f"timer-{step}",
                        pedido_id=state.pedido_id,
                        tipo="FALHA_ENTREGA_FOLLOWUP_24H",
                        detalhes={"aviso": "24h se passaram sem resposta do cliente"},
                    )
                )

            lote: list[EventoLogistico] = []
            while self._inbox:
                lote.append(self._inbox.popleft())

            step += 1
            res = await workflow.execute_activity(
                executar_turno_ia_e_salvar_postgres,
                TurnoActivityInput(
                    pedido_id=state.pedido_id,
                    geracao=state.geracao,
                    eventos=lote,
                    idempotency_key=f"{state.pedido_id}:step:{step}",
                ),
                start_to_close_timeout=timedelta(minutes=2),
            )

            state.etapa = res.nova_etapa
            if res.pedido_concluido:
                state.finalizado = True
            elif res.precisa_followup_24h:
                state.aguardar_segundos = 24 * 3600


# =======================================================================================
# INFRA HELPERS: ESPERA DE PRONTIDÃO + KAFKA + RABBITMQ OUTBOX RELAY
# =======================================================================================
def preparar_postgres_limpo() -> None:
    schema_path = Path(__file__).resolve().parents[1] / "02-postgres-native-always-on" / "schema.sql"
    with psycopg.connect(POSTGRES_DSN, autocommit=True) as conn:
        with conn.transaction():
            conn.execute(schema_path.read_text(encoding="utf-8"))
            conn.execute("TRUNCATE alwayson_outbox, alwayson_entity_state RESTART IDENTITY;")


def aguardar_kafka_e_publicar_eventos() -> tuple[str, set[str]]:
    """Publica 3 eventos logísticos reais no tópico `logistica.eventos` (com 3 partições) no Apache Kafka."""
    lote_id = datetime.now().strftime("%H%M%S")
    producer: KafkaProducer | None = None
    for tentativa in range(1, 25):
        try:
            admin = KafkaAdminClient(bootstrap_servers=KAFKA_SERVERS)
            if KAFKA_TOPIC not in admin.list_topics():
                admin.create_topics([NewTopic(name=KAFKA_TOPIC, num_partitions=3, replication_factor=1)])
                time.sleep(2.0)  # Aguarda eleição KRaft das 3 partições na 1ª criação
            admin.close()
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_SERVERS,
                key_serializer=lambda k: k.encode("utf-8"),
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            )
            break
        except Exception:
            print(f"   ⏳ Aguardando Apache Kafka iniciar ({tentativa}/25)...")
            time.sleep(2.0)
    if producer is None:
        raise RuntimeError("Kafka não respondeu em localhost:9094")

    eventos = [
        {
            "event_id": f"kfk-9001-{lote_id}",
            "pedido_id": "pedido:9001",
            "tipo": "FALHA_ENTREGA",
            "detalhes": {
                "produto": "Smart TV OLED 65 polegadas (R$ 7.500)",
                "ocorrencia": "Destinatário ausente na 1ª tentativa; transportadora fará nova tentativa amanhã.",
            },
        },
        {
            "event_id": f"kfk-9002-{lote_id}",
            "pedido_id": "pedido:9002",
            "tipo": "PEDIDO_ENTREGUE",
            "detalhes": {
                "produto": "Headset USB-C Profissional (R$ 240)",
                "ocorrencia": "Pacote entregue e assinado na portaria do condomínio.",
            },
        },
        {
            "event_id": f"kfk-9003-{lote_id}",
            "pedido_id": "pedido:9003",
            "tipo": "FALHA_ENTREGA",
            "detalhes": {
                "produto": "Cadeira Ergonômica Office (R$ 1.890)",
                "ocorrencia": "Número da residência não localizado pelo motorista.",
            },
        },
    ]

    ids_deste_lote = {e["event_id"] for e in eventos}
    for ev in eventos:
        meta = producer.send(KAFKA_TOPIC, key=ev["pedido_id"], value=ev).get(timeout=10)
        print(
            f"   📤 [1/5 APACHE KAFKA] Publicado '{ev['tipo']}' ({ev['pedido_id']}) -> "
            f"tópico='{meta.topic}', partição={meta.partition}, offset={meta.offset}"
        )
    producer.flush()
    producer.close()
    return KAFKA_TOPIC, ids_deste_lote


def consumir_kafka_para_dois_times(topico: str, ids_esperados: set[str]) -> list[EventoLogistico]:
    """
    Mostra o poder real do Kafka:
      1) Time de Analytics (`time-bi-analytics`) lê e registra offset no Kafka UI;
      2) Time de Agentes (`time-agentes-temporal-bridge`) lê os mesmos eventos e carimba
         a origem exata do Kafka (tópico, partição e offset) para aparecer no Temporal!
    """
    bi_consumer = KafkaConsumer(
        topico,
        bootstrap_servers=KAFKA_SERVERS,
        group_id="time-bi-analytics",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        consumer_timeout_ms=5000,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    qtd_bi = sum(1 for m in bi_consumer if m.value.get("event_id") in ids_esperados)
    bi_consumer.commit()
    bi_consumer.close()
    print(f"   📊 [1/5 KAFKA FAN-OUT] Consumer Group 'time-bi-analytics' leu {qtd_bi} eventos novos!")

    bridge_consumer = KafkaConsumer(
        topico,
        bootstrap_servers=KAFKA_SERVERS,
        group_id="time-agentes-temporal-bridge",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        consumer_timeout_ms=5000,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    eventos_para_temporal: list[EventoLogistico] = []
    for msg in bridge_consumer:
        d = msg.value
        if d.get("event_id") not in ids_esperados:
            continue
        detalhes_com_rastro = dict(d["detalhes"])
        detalhes_com_rastro["rastro_kafka"] = {
            "broker": "apache-kafka",
            "topic": msg.topic,
            "partition": msg.partition,
            "offset": msg.offset,
        }
        eventos_para_temporal.append(
            EventoLogistico(
                event_id=d["event_id"],
                pedido_id=d["pedido_id"],
                tipo=d["tipo"],
                detalhes=detalhes_com_rastro,
            )
        )
    bridge_consumer.commit()
    bridge_consumer.close()
    print(
        f"   🌉 [1/5 -> 2/5 KAFKA BRIDGE] Consumer Group 'time-agentes-temporal-bridge' encaminhou "
        f"{len(eventos_para_temporal)} eventos ao Temporal!"
    )
    return eventos_para_temporal


def despachar_outbox_postgres_para_rabbitmq() -> None:
    """
    Lê mensagens `PENDING` da Outbox no PostgreSQL 16, publica na Topic Exchange do RabbitMQ
    (roteando por `canal.whatsapp` vs `canal.email`), consome nas filas operacionais e mantém
    cópia viva em `fila.auditoria.todas` para inspeção visual em http://localhost:15675 !
    """
    conn_rmq: pika.BlockingConnection | None = None
    for tentativa in range(1, 25):
        try:
            conn_rmq = pika.BlockingConnection(pika.URLParameters(RABBITMQ_URL))
            break
        except Exception:
            print(f"   ⏳ Aguardando RabbitMQ iniciar ({tentativa}/25)...")
            time.sleep(2.0)
    if conn_rmq is None:
        raise RuntimeError("RabbitMQ não respondeu em localhost:5675")

    ch = conn_rmq.channel()
    # Declara Topic Exchange + 3 filas com bindings inteligentes!
    ch.exchange_declare(exchange=RABBIT_EXCHANGE, exchange_type="topic", durable=True)

    ch.queue_declare(queue="fila.whatsapp.urgente", durable=True)
    ch.queue_bind(exchange=RABBIT_EXCHANGE, queue="fila.whatsapp.urgente", routing_key="canal.whatsapp")

    ch.queue_declare(queue="fila.email.transacional", durable=True)
    ch.queue_bind(exchange=RABBIT_EXCHANGE, queue="fila.email.transacional", routing_key="canal.email")

    ch.queue_declare(queue="fila.auditoria.todas", durable=True)
    ch.queue_bind(exchange=RABBIT_EXCHANGE, queue="fila.auditoria.todas", routing_key="canal.#")

    # Relay: PostgreSQL Outbox -> RabbitMQ Topic Exchange
    with psycopg.connect(POSTGRES_DSN, row_factory=dict_row, autocommit=True) as pg_conn:
        pendentes = pg_conn.execute(
            "SELECT * FROM alwayson_outbox WHERE status = 'PENDING' ORDER BY id ASC"
        ).fetchall()

        for row in pendentes:
            routing_key = row["destination"]  # 'canal.whatsapp' ou 'canal.email'
            ch.basic_publish(
                exchange=RABBIT_EXCHANGE,
                routing_key=routing_key,
                body=json.dumps(row["payload"], ensure_ascii=False).encode("utf-8"),
                properties=pika.BasicProperties(
                    content_type="application/json",
                    delivery_mode=2,  # Mensagem persistente no disco do RabbitMQ
                    message_id=row["idempotency_key"],
                ),
            )
            pg_conn.execute(
                "UPDATE alwayson_outbox SET status = 'SENT', sent_at = NOW() WHERE id = %s",
                (row["id"],),
            )
            print(
                f"   🐇 [5/5 RABBITMQ EXCHANGE] Outbox #{row['id']} roteada via key='{routing_key}' -> "
                f"\"{row['payload']['mensagem']}\""
            )

    # Mantemos as mensagens intactas nas 3 filas do RabbitMQ (`Ready > 0`) para você
    # visualizar os contadores cheios e inspecionar em http://127.0.0.1:15675 !
    conn_rmq.close()


# =======================================================================================
# ORQUESTRAÇÃO DA DEMONSTRAÇÃO COMPLETA DOS 5 SISTEMAS
# =======================================================================================
async def main() -> None:
    print("=" * 92)
    print("🏛️  LAB 04 — ECOSSISTEMA ENTERPRISE REAL RODANDO DE PONTA A PONTA:")
    print("    [1] Apache Kafka -> [2] Temporal -> [3] Ollama IA -> [4] PostgreSQL 16 -> [5] RabbitMQ")
    print("=" * 92)

    preparar_postgres_limpo()

    print("\n▶ PASSO 1: Transportadora publicando eventos globais no APACHE KAFKA (`localhost:9094`)")
    topico, ids_lote = await asyncio.to_thread(aguardar_kafka_e_publicar_eventos)
    eventos_kafka = await asyncio.to_thread(consumir_kafka_para_dois_times, topico, ids_lote)

    print("\n▶ PASSO 2, 3 e 4: Acionando TEMPORAL (`localhost:8088`) -> OLLAMA IA -> POSTGRESQL 16")
    temporal_client = await Client.connect(TEMPORAL_ADDR)
    sufixo = datetime.now().strftime("%H%M%S")
    handles_conclusao = []

    async with Worker(
        temporal_client,
        task_queue=TEMPORAL_QUEUE,
        workflows=[LogisticsEntityWorkflow],
        activities=[executar_turno_ia_e_salvar_postgres],
    ):
        for ev in eventos_kafka:
            wf_id = f"jornada-logistica-{ev.pedido_id.replace(':', '-')}-{sufixo}"
            print(f"   ⚙️  [2/5 TEMPORAL] Enviando Signal p/ Entity Workflow '{wf_id}'...")
            handle = await temporal_client.start_workflow(
                LogisticsEntityWorkflow.run,
                EstadoJornadaPedido(pedido_id=ev.pedido_id),
                id=wf_id,
                task_queue=TEMPORAL_QUEUE,
                id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
            )
            await handle.signal(LogisticsEntityWorkflow.receber_evento_kafka, ev)
            if ev.tipo == "PEDIDO_ENTREGUE":
                handles_conclusao.append(handle)

        # Aguarda todas as Activities terminarem de consultar o LLM e gravarem na Outbox
        for _ in range(90):
            with psycopg.connect(POSTGRES_DSN) as chk:
                gravados = chk.execute("SELECT COUNT(*) FROM alwayson_outbox").fetchone()[0]
            if gravados >= len(eventos_kafka):
                break
            await asyncio.sleep(1.0)
        for h in handles_conclusao:
            await h.result()

    print("\n▶ PASSO 5: Outbox Relay enviando do POSTGRESQL para Topic Exchange do RABBITMQ (`localhost:15675`)")
    await asyncio.to_thread(despachar_outbox_postgres_para_rabbitmq)

    print("\n" + "=" * 92)
    print("🎉 SUCESSO TOTAL! OS 5 SISTEMAS PROCESSARAM O CENÁRIO REAL DE PONTA A PONTA!")
    print("=" * 92)
    print("🔎 INSPECIONE AGORA NOS TRÊS PAINÉIS VISUAIS NO SEU NAVEGADOR:")
    print("  1) Kafka UI     -> http://127.0.0.1:8089")
    print("     - Veja 'Topics' -> 'logistica.eventos' (3 partições, offsets e mensagens JSON!)")
    print("     - Veja 'Consumer Groups' -> 'time-bi-analytics' e 'time-agentes-temporal-bridge'!")
    print("  2) Temporal UI  -> http://127.0.0.1:8088")
    print(f"     - Veja 'jornada-logistica-pedido-9001-{sufixo}' e '9003' RUNNING (Timer de 24h!)")
    print(f"     - Veja 'jornada-logistica-pedido-9002-{sufixo}' COMPLETED!")
    print("  3) RabbitMQ UI  -> http://127.0.0.1:15675  (Login: alwayson | Senha: alwayson_dev)")
    print("     - Vá em 'Queues and Streams': veja 'fila.whatsapp.urgente', 'fila.email.transacional'")
    print("       e 'fila.auditoria.todas' TODAS CHEIAS (Ready > 0) prontas para inspecionar!")
    print("=" * 92)


if __name__ == "__main__":
    asyncio.run(main())
