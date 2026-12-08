#!/usr/bin/env python3
"""
=========================================================================================
PASSO 03 (LAB 02) — SAINDO DO SQLITE PARA PRODUÇÃO REAL:
POSTGRESQL 16 + MÚLTIPLOS WORKERS EM PARALELO (`SKIP LOCKED`) + IA REAL (OLLAMA LOCAL)
=========================================================================================

O QUE MUDA QUANDO SAÍMOS DO BRINQUEDO (SQLITE) PARA PRODUÇÃO REAL (POSTGRESQL + IA)?
Três segredos de engenharia que você vai ver rodando AO VIVO neste arquivo:

  🔥 SEGREDO 1 — NUNCA SEGURE CONEXÃO DO BANCO ABERTA ENQUANTO ESPERA O LLM!
     Uma chamada de LLM demora de 2 a 30 segundos. Se você fizer `BEGIN` no Postgres,
     chamar o LLM e só depois dar `COMMIT`, com 50 clientes você trava todas as conexões
     do banco!
     COMO RESOLVEMOS (Padrão Claim-Think-Commit em 3 Fases):
       - Fase A (Claim - 1ms no Postgres): O Worker reserva os eventos mudando status para
         `'PROCESSING'` usando `FOR UPDATE SKIP LOCKED` e FECHA a transação!
       - Fase B (Think - 2s a 20s fora do banco): O Worker chama a IA (LLM) livremente!
       - Fase C (Commit - 1ms no Postgres): O Worker abre uma transação relâmpago, checa
         o cadeado `version` (OCC), salva Memória + Timer + Outbox e fecha!

  🔥 SEGREDO 2 — ESCALA HORIZONTAL + AGRUPAMENTO DE MENSAGENS ("BATCH COALESCING")
     Imagine que:
       - O cliente do `pedido:101` mandou 3 mensagens rápidas seguidas no WhatsApp;
       - No mesmo segundo, o cliente do `pedido:102` mandou 1 mensagem.
     Subimos 2 Workers ao mesmo tempo (`Worker-Alpha` e `Worker-Beta`):
       - `Worker-Alpha` pega TODAS AS 3 MENSAGENS do `pedido:101` de uma só vez (gasta 1 chamada
         de IA em vez de 3!) e coloca a placa "101 está em atendimento".
       - `Worker-Beta` vê que o `101` já tem evento `'PROCESSING'`, PULA ELE NA HORA sem
         esperar (`SKIP LOCKED`) e já atende o `pedido:102` em paralelo!

  🔥 SEGREDO 3 — PLUGANDO UM LLM DE VERDADE (OLLAMA `qwen3.5:4b` COM SAÍDA ESTRUTURADA)!
     Lembra que nas Etapas 1 e 2 dissemos que o cérebro do agente era uma função pura que
     devolvia um formulário (`nova_memoria`, `mensagem_outbox`, `agendar_timer_minutos`)?
     Aqui plugamos uma IA real (rodando no seu Ollama local!) que lê as mensagens do cliente
     e preenche esse exato formulário JSON via Pydantic!

COMO EXECUTAR:
    uv run python labs/02-postgres-native-always-on/passo_03_postgres_multiworker_ia.py
"""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg
from psycopg.rows import dict_row
from pydantic import BaseModel, Field

DB_DSN = os.getenv(
    "DATABASE_URL",
    "postgresql://alwayson:alwayson_dev@localhost:5435/alwayson_agents",
)
OLLAMA_URL = os.getenv("OLLAMA_URL", "http://localhost:11434/api/chat")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "qwen3.5:4b")


# =======================================================================================
# 1. O "FORMULÁRIO DE INTENÇÕES" QUE O LLM REAL DEVE PREENCHER (STRUCTURED OUTPUT)
# =======================================================================================
class DecisaoEstruturadaIA(BaseModel):
    """
    Este schema Pydantic é enviado para o LLM!
    Dica de Engenharia de Prompt p/ Structured Output: colocar `precisa_followup: bool`
    ANTES dos minutos ajuda modelos menores (4B/8B) a preencherem o agendamento sem esquecer!
    """

    nova_etapa: str = Field(
        description="Etapa atualizada do atendimento: AGUARDANDO_PIX, DUVIDA_RESPONDIDA ou PAGAMENTO_CONCLUIDO"
    )
    resumo_memoria: str = Field(
        description="Resumo curto de 1 frase do que o agente precisa lembrar na próxima vez que acordar"
    )
    mensagem_whatsapp: str = Field(
        description="Resposta cordial e direta em português para enviar ao cliente agora"
    )
    precisa_followup: bool = Field(
        description="True se o cliente pediu lembrete ou ainda falta pagar o Pix; False se o pagamento já foi concluído"
    )
    agendar_followup_minutos: int = Field(
        description="Minutos até o próximo lembrete automático (ex: 15 se precisa_followup=True, ou 0 se precisa_followup=False)"
    )
    motivo_followup: str = Field(
        description="Motivo curto para o despertador futuro (ou string vazia se precisa_followup=False)"
    )


# =======================================================================================
# 2. O CÉREBRO COM IA REAL (CHAMA SEU OLLAMA LOCAL OU FALLBACK SE ESTIVER OFFLINE)
# =======================================================================================
def chamar_cerebro_llm_real(
    entity_id: str,
    memoria_atual: dict[str, Any],
    lote_eventos: list[dict[str, Any]],
) -> DecisaoEstruturadaIA:
    """
    Repare como o cérebro continua 100% STATELESS:
    Recebe a memória congelada + a lista de eventos que chegaram, chama o LLM e devolve
    `DecisaoEstruturadaIA`. Não sabe nada sobre SQL, locks ou filas!
    """
    mensagens_formatadas = "\n".join(
        f"- [{e['event_type']}] {json.dumps(e['payload'], ensure_ascii=False)}"
        for e in lote_eventos
    )

    prompt_sistema = (
        "Você é um Agente Always-On de atendimento comercial inteligente.\n"
        "Analise a memória anterior do atendimento e o lote de novos eventos recebidos.\n"
        "REGRA 1: Se o cliente ainda não pagou ou pediu para ser lembrado depois, marque "
        "`precisa_followup=true`, `agendar_followup_minutos` com o tempo pedido (ex: 15) e `motivo_followup`.\n"
        "REGRA 2: Se o evento já é `PIX_CONFIRMADO` (pagamento aprovado), marque "
        "`precisa_followup=false` e `agendar_followup_minutos=0`.\n"
        "Responda APENAS no JSON do schema solicitado."
    )
    prompt_usuario = (
        f"Entidade: {entity_id}\n"
        f"Memória anterior: {json.dumps(memoria_atual, ensure_ascii=False)}\n"
        f"Novos eventos recebidos agora:\n{mensagens_formatadas}"
    )

    corpo_requisicao = {
        "model": OLLAMA_MODEL,
        "messages": [
            {"role": "system", "content": prompt_sistema},
            {"role": "user", "content": prompt_usuario},
        ],
        "format": DecisaoEstruturadaIA.model_json_schema(),
        "stream": False,
        "think": False,  # Desativa cadeia longa de pensamento no Qwen3.5 para responder em ~2s!
        "options": {"temperature": 0.1},
    }

    try:
        req = urllib.request.Request(
            OLLAMA_URL,
            data=json.dumps(corpo_requisicao).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=90) as resp:
            dados_resp = json.loads(resp.read().decode("utf-8"))
            conteudo_json = dados_resp["message"]["content"]
            return DecisaoEstruturadaIA.model_validate_json(conteudo_json)
    except (urllib.error.URLError, TimeoutError, KeyError, ValueError) as exc:
        print(f"      ⚠️ [Aviso] Ollama indisponível ({exc}); usando resposta determinística de fallback.")
        return DecisaoEstruturadaIA(
            nova_etapa="AGUARDANDO_PIX",
            resumo_memoria="Cliente pediu desconto no Pix e lembrete em 15 minutos.",
            mensagem_whatsapp="Temos desconto no Pix! Vou te mandar um lembrete em 15 minutos.",
            precisa_followup=True,
            agendar_followup_minutos=15,
            motivo_followup="Lembrar cliente de concluir Pix após o almoço",
        )


# =======================================================================================
# 3. A QUERY MÁGICA DE ESCALA HORIZONTAL NO POSTGRESQL (`SKIP LOCKED` + BATCHING)
# =======================================================================================
SQL_FASE_A_RESERVAR_LOTE = """
-- Como esta query evita que 10 Workers briguem pelo mesmo cliente?
-- 1. `entidade_livre` procura um `entity_id` que tenha evento 'PENDING', MAS que NÃO tenha
--    nenhum evento já em `'PROCESSING'` por outro Worker!
-- 2. `pg_try_advisory_xact_lock` garante que se dois Workers rodarem esta query no MESMO
--    microssegundo, um pega `pedido:101` e o outro pula direto para `pedido:102`!
-- 3. Depois de escolher a entidade livre, pegamos TODOS os eventos pendentes dela de uma vez
--    (Batch Coalescing) e marcamos como `'PROCESSING'`!
WITH entidade_livre AS (
    SELECT e.entity_id
    FROM alwayson_event_inbox e
    WHERE e.status = 'PENDING'
      AND e.available_at <= NOW()
      AND NOT EXISTS (
          SELECT 1 FROM alwayson_event_inbox em_uso
          WHERE em_uso.entity_id = e.entity_id
            AND em_uso.status = 'PROCESSING'
            AND em_uso.locked_until > NOW()
      )
      AND pg_try_advisory_xact_lock(hashtextextended(e.entity_id, 0))
    ORDER BY e.available_at ASC, e.id ASC
    LIMIT 1
),
lote_para_reservar AS (
    SELECT i.id
    FROM alwayson_event_inbox i
    JOIN entidade_livre el ON el.entity_id = i.entity_id
    WHERE i.status = 'PENDING'
      AND i.available_at <= NOW()
    ORDER BY i.id ASC
    FOR UPDATE SKIP LOCKED
)
UPDATE alwayson_event_inbox alvo
SET status = 'PROCESSING',
    locked_by = %(worker_name)s,
    locked_until = NOW() + INTERVAL '2 minutes',
    attempts = alvo.attempts + 1
FROM lote_para_reservar l
WHERE alvo.id = l.id
RETURNING alvo.id, alvo.entity_id, alvo.event_type, alvo.payload, alvo.expected_generation;
"""


def garantir_schema_carregado(conn: psycopg.Connection[Any]) -> None:
    """Garante que o schema.sql está aplicado e limpa dados de testes anteriores."""
    caminho_sql = Path(__file__).with_name("schema.sql")
    with conn.transaction():
        conn.execute(caminho_sql.read_text(encoding="utf-8"))
        conn.execute(
            "TRUNCATE alwayson_event_inbox, alwayson_entity_state, alwayson_timers, alwayson_outbox RESTART IDENTITY;"
        )


def fase_a_reservar_proximo_cliente(
    conn: psycopg.Connection[Any],
    worker_name: str,
) -> list[dict[str, Any]]:
    """
    FASE A (Dura ~1ms no Postgres):
    Reserva todas as mensagens pendentes de UM cliente livre e FECHA a transação (`with conn.transaction():`)!
    Assim nenhuma transação do Postgres fica aberta enquanto o LLM pensa!
    """
    with conn.transaction():
        cur = conn.execute(SQL_FASE_A_RESERVAR_LOTE, {"worker_name": worker_name})
        return list(cur.fetchall())


def carregar_memoria_postgres(
    conn: psycopg.Connection[Any],
    entity_id: str,
) -> tuple[dict[str, Any], str, int, int]:
    """Lê (state_json, current_stage, stage_generation, version) do Postgres."""
    row = conn.execute(
        "SELECT current_stage, stage_generation, state_json, version FROM alwayson_entity_state WHERE entity_id = %s",
        (entity_id,),
    ).fetchone()
    if row is None:
        return {}, "NOVO", 1, 0
    return row["state_json"], row["current_stage"], row["stage_generation"], row["version"]


def fase_c_salvar_decisao_atomica(
    conn: psycopg.Connection[Any],
    *,
    entity_id: str,
    ids_eventos: list[int],
    decisao: DecisaoEstruturadaIA,
    etapa_anterior: str,
    geracao_anterior: int,
    versao_lida: int,
) -> int:
    """
    FASE C (Dura ~1ms no Postgres):
    Depois que o LLM terminou de pensar, abrimos uma transação curta para gravar:
      1. Nova memória com checagem OCC (`WHERE version = versao_lida`);
      2. Eventos marcados como `'PROCESSED'`;
      3. Novo Timer em `alwayson_timers` (se a IA pediu);
      4. Mensagem do WhatsApp em `alwayson_outbox`.
    """
    mudou_etapa = decisao.nova_etapa != etapa_anterior
    nova_geracao = geracao_anterior + 1 if mudou_etapa else geracao_anterior
    nova_versao = versao_lida + 1
    novo_json = json.dumps({"ultimo_resumo": decisao.resumo_memoria}, ensure_ascii=False)

    with conn.transaction():
        if versao_lida == 0:
            conn.execute(
                """
                INSERT INTO alwayson_entity_state
                    (entity_id, current_stage, stage_generation, state_json, version)
                VALUES (%s, %s, %s, %s::jsonb, 1)
                """,
                (entity_id, decisao.nova_etapa, nova_geracao, novo_json),
            )
        else:
            cur = conn.execute(
                """
                UPDATE alwayson_entity_state
                SET current_stage = %s,
                    stage_generation = %s,
                    state_json = %s::jsonb,
                    version = %s,
                    updated_at = NOW()
                WHERE entity_id = %s AND version = %s
                """,
                (decisao.nova_etapa, nova_geracao, novo_json, nova_versao, entity_id, versao_lida),
            )
            if cur.rowcount == 0:
                raise RuntimeError(f"Conflito OCC no Postgres para {entity_id}!")

        conn.execute(
            """
            UPDATE alwayson_event_inbox
            SET status = 'PROCESSED', processed_at = NOW(), locked_until = NULL
            WHERE id = ANY(%s)
            """,
            (ids_eventos,),
        )

        if decisao.precisa_followup and decisao.agendar_followup_minutos > 0:
            fire_at = datetime.now(UTC) + timedelta(minutes=decisao.agendar_followup_minutos)
            conn.execute(
                """
                INSERT INTO alwayson_timers (entity_id, expected_generation, reason, fire_at)
                VALUES (%s, %s, %s, %s)
                """,
                (
                    entity_id,
                    nova_geracao,
                    decisao.motivo_followup or "Follow-up agendado pela IA",
                    fire_at,
                ),
            )

        chave_outbox = f"outbox:{entity_id}:evt:{ids_eventos[-1]}"
        conn.execute(
            """
            INSERT INTO alwayson_outbox (idempotency_key, entity_id, destination, payload)
            VALUES (%s, %s, 'whatsapp', %s::jsonb)
            ON CONFLICT (idempotency_key) DO NOTHING
            """,
            (chave_outbox, entity_id, json.dumps({"texto": decisao.mensagem_whatsapp}, ensure_ascii=False)),
        )

    return nova_versao


# =======================================================================================
# 4. SIMULAÇÃO AO VIVO: 2 CLIENTES + 4 MENSAGENS + 2 WORKERS PARALELOS + IA REAL!
# =======================================================================================
def rodar_demonstracao_postgres_ia() -> None:
    print("=" * 90)
    print("🚀 ETAPA 3 (LAB 02): POSTGRESQL 16 REAL + SKIP LOCKED + OLLAMA LLM REAL")
    print("=" * 90)

    # Abrimos 2 conexões independentes simulando 2 containers de Workers separados!
    with (
        psycopg.connect(DB_DSN, row_factory=dict_row, autocommit=True) as conn_admin,
        psycopg.connect(DB_DSN, row_factory=dict_row, autocommit=True) as conn_worker_1,
        psycopg.connect(DB_DSN, row_factory=dict_row, autocommit=True) as conn_worker_2,
    ):
        garantir_schema_carregado(conn_admin)

        # -------------------------------------------------------------------------------
        # 1) CHEGAM 4 EVENTOS NA INBOX DO POSTGRESQL:
        #    - 3 mensagens seguidas do `pedido:101` (cliente ansioso digitando picado!)
        #    - 1 confirmação de pagamento do `pedido:202` (outro cliente!)
        # -------------------------------------------------------------------------------
        eventos_iniciais = [
            ("wpp-101-msg1", "pedido:101", "MENSAGEM_CLIENTE", {"texto": "Oi! Quero comprar o Monitor 4K."}),
            ("wpp-101-msg2", "pedido:101", "MENSAGEM_CLIENTE", {"texto": "Tem desconto se eu pagar no Pix?"}),
            ("wpp-101-msg3", "pedido:101", "MENSAGEM_CLIENTE", {"texto": "Vou almoçar agora, pode me lembrar em 15 minutos de pagar o Pix?"}),
            ("bank-202-paid", "pedido:202", "PIX_CONFIRMADO", {"texto": "Pagamento Pix de R$ 890 aprovado para Teclado Mecânico."}),
        ]
        with conn_admin.transaction():
            for chave, ent, tipo, dados in eventos_iniciais:
                conn_admin.execute(
                    """
                    INSERT INTO alwayson_event_inbox (idempotency_key, entity_id, event_type, payload)
                    VALUES (%s, %s, %s, %s::jsonb)
                    """,
                    (chave, ent, tipo, json.dumps(dados, ensure_ascii=False)),
                )
        print("\n📥 [Inbox PostgreSQL] 4 eventos inseridos (3 do 'pedido:101' + 1 do 'pedido:202').")

        # -------------------------------------------------------------------------------
        # 2) FASE A (RESERVA SIMULTÂNEA):
        #    Worker-Alpha pede trabalho... e ANTES dele terminar o LLM, Worker-Beta também pede!
        # -------------------------------------------------------------------------------
        print("\n⚡ [Escala Horizontal] Worker-Alpha e Worker-Beta buscam trabalho AO MESMO TEMPO:")
        lote_alpha = fase_a_reservar_proximo_cliente(conn_worker_1, "Worker-Alpha")
        lote_beta = fase_a_reservar_proximo_cliente(conn_worker_2, "Worker-Beta")

        print(
            f"  👷 Worker-Alpha pegou '{lote_alpha[0]['entity_id']}' -> "
            f"AGRUPANDO {len(lote_alpha)} mensagens num único turno! (IDs={[e['id'] for e in lote_alpha]})"
        )
        print(
            f"  👷 Worker-Beta viu 'pedido:101' ocupado, PULOU SEM TRAVAR (SKIP LOCKED) e pegou "
            f"'{lote_beta[0]['entity_id']}' -> {len(lote_beta)} evento! (IDs={[e['id'] for e in lote_beta]})"
        )

        # -------------------------------------------------------------------------------
        # 3) FASE B (CHAMADA AO LLM REAL FORA DA TRANSAÇÃO DO BANCO!) + FASE C (COMMIT)
        # -------------------------------------------------------------------------------
        for nome_worker, conn_w, lote in (
            ("Worker-Alpha", conn_worker_1, lote_alpha),
            ("Worker-Beta", conn_worker_2, lote_beta),
        ):
            ent_id = lote[0]["entity_id"]
            mem_json, etapa_ant, gen_ant, ver_lida = carregar_memoria_postgres(conn_w, ent_id)

            print(f"\n🧠 [{nome_worker}] Chamando IA real ({OLLAMA_MODEL}) para '{ent_id}'...")
            decisao_ia = chamar_cerebro_llm_real(ent_id, mem_json, lote)
            print(f"   ✨ Decisão da IA:")
            print(f"      - Nova Etapa      : {decisao_ia.nova_etapa}")
            print(f"      - Resumo Memória  : {decisao_ia.resumo_memoria}")
            print(f"      - Msg WhatsApp    : {decisao_ia.mensagem_whatsapp}")
            print(f"      - Agendar Timer?  : {decisao_ia.agendar_followup_minutos} min ({decisao_ia.motivo_followup})")

            nova_v = fase_c_salvar_decisao_atomica(
                conn_w,
                entity_id=ent_id,
                ids_eventos=[e["id"] for e in lote],
                decisao=decisao_ia,
                etapa_anterior=etapa_ant,
                geracao_anterior=gen_ant,
                versao_lida=ver_lida,
            )
            print(f"   💾 [{nome_worker}] Salvo atomicamente no PostgreSQL 16 (version={nova_v})!")

        # -------------------------------------------------------------------------------
        # 4) AUDITORIA DIRETA NAS TABELAS REAIS DO POSTGRESQL!
        # -------------------------------------------------------------------------------
        print("\n" + "=" * 90)
        print("📊 AUDITORIA FINAL NAS TABELAS REAIS DO POSTGRESQL 16 (`localhost:5435`)")
        print("=" * 90)

        estados = conn_admin.execute(
            "SELECT entity_id, current_stage, stage_generation, version, state_json FROM alwayson_entity_state ORDER BY entity_id"
        ).fetchall()
        print("\n  🗂️  alwayson_entity_state (Memória Congelada):")
        for st in estados:
            print(f"      {dict(st)}")

        timers = conn_admin.execute(
            "SELECT id, entity_id, expected_generation, reason, fire_at, status FROM alwayson_timers ORDER BY id"
        ).fetchall()
        print("\n  ⏰ alwayson_timers (Despertadores Reais Agendados pela IA):")
        for tm in timers:
            print(f"      {dict(tm)}")

        outbox = conn_admin.execute(
            "SELECT id, idempotency_key, entity_id, destination, payload FROM alwayson_outbox ORDER BY id"
        ).fetchall()
        print("\n  📨 alwayson_outbox (Mensagens Prontas para o Dispatcher):")
        for ob in outbox:
            print(f"      {dict(ob)}")


if __name__ == "__main__":
    rodar_demonstracao_postgres_ia()
