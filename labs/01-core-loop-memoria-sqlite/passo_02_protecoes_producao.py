#!/usr/bin/env python3
"""
=========================================================================================
PASSO 02 — OS 4 DESASTRES DE PRODUÇÃO (E COMO BLINDAR AS 4 GAVETAS PASSO A PASSO)
=========================================================================================

CONTINUAÇÃO DIRETA DO `passo_00` E `passo_01` (MESMA HISTÓRIA DO PEDIDO PIX!):

Nos passos 00 e 01, vimos o "Caminho Feliz": 1 cliente faz o pedido, espera, o timer toca
e o agente cobra. Mas no PRIMEIRO DIA em produção real, acontecem 4 desastres clássicos:

  💥 DESASTRE 1 (Webhook Duplicado):
     A internet oscila e o banco envia 2 vezes o aviso "PEDIDO_CRIADO" ou "PIX_PAGO".
     Sem proteção -> o agente acorda 2 vezes, gasta tokens 2 vezes e manda 2 WhatsApps iguais!
     🛡️ SOLUÇÃO: Coluna `chave_unica UNIQUE` na tabela `inbox` (Idempotência).

  💥 DESASTRE 2 (O "Timer Zumbi" — Cobrar quem já pagou!):
     Às 12:00 o agente agenda um timer para 12:15 ("Cobrar Pix").
     Às 12:03 o cliente PAGA o Pix! O pedido muda para a etapa "PAGO".
     Às 12:15 aquele timer antigo acorda e manda: "Ei, pague seu Pix!" para quem JÁ PAGOU!
     🛡️ SOLUÇÃO: Contador `geracao` na memória + `geracao_esperada` no timer.
                 Mudou de etapa? `geracao` sobe de 1 para 2! Timer da geração 1 é jogado no lixo!

  💥 DESASTRE 3 (Dois Workers Brigando — Race Condition / Lost Update):
     Dois workers pegam eventos do mesmo `pedido:101` ao mesmo tempo.
     Ambos leem a ficha na `versao = 1`.
     Worker A salva "PIX PAGO!" (`versao` vira 2).
     Worker B (que estava num LLM lento) termina 3 segundos depois e salva por cima,
     APAGANDO a informação de que o cliente pagou!
     🛡️ SOLUÇÃO: Coluna `versao` na tabela `memoria` com `WHERE versao = versao_que_eu_li` (OCC).

  💥 DESASTRE 4 (O Agente Chato em Loop Infinito):
     O LLM alucina e decide agendar mais um timer de 15 em 15 minutos para sempre!
     🛡️ SOLUÇÃO: Trava rígida no código do Worker (`MAX_COBRANCAS = 2`), fora do LLM!

COMO EXECUTAR:
    python3 labs/01-core-loop-memoria-sqlite/passo_02_protecoes_producao.py
"""

from __future__ import annotations

import json
import sqlite3


class ConflitoDeConcorrenciaError(RuntimeError):
    """Erro disparado quando outro Worker alterou a ficha do cliente antes de terminarmos."""


# =======================================================================================
# 1. AS MESMAS 4 GAVETAS DO PASSO 00, AGORA COM AS COLUNAS DE ESCUDO (🛡️)
# =======================================================================================
def criar_banco_blindado() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row

    conn.executescript(
        """
        -- GAVETA 1: INBOX
        -- 🛡️ Novidade 1: `chave_unica UNIQUE` -> bloqueia webhooks repetidos na porta!
        -- 🛡️ Novidade 2: `geracao_esperada`   -> se veio de um timer, diz de qual etapa ele era!
        CREATE TABLE inbox (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            chave_unica TEXT NOT NULL UNIQUE,
            agente_id TEXT NOT NULL,
            tipo_evento TEXT NOT NULL,
            dados TEXT NOT NULL,
            geracao_esperada INTEGER,
            status TEXT NOT NULL
        );

        -- GAVETA 2: MEMÓRIA
        -- 🛡️ Novidade: `versao` -> começa em 1 e sobe +1 a cada salvamento.
        --               Serve como cadeado matemático contra 2 workers salvando juntos!
        CREATE TABLE memoria (
            agente_id TEXT PRIMARY KEY,
            estado_json TEXT NOT NULL,
            versao INTEGER NOT NULL
        );

        -- GAVETA 3: TIMERS
        -- 🛡️ Novidade: `geracao_esperada` -> carimba em qual geração do pedido o timer nasceu!
        CREATE TABLE timers (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            agente_id TEXT NOT NULL,
            geracao_esperada INTEGER NOT NULL,
            motivo TEXT NOT NULL,
            acordar_em TEXT NOT NULL,
            status TEXT NOT NULL
        );

        -- GAVETA 4: OUTBOX
        -- 🛡️ Novidade: `chave_unica UNIQUE` -> garante que a mesma resposta nunca saia 2x!
        CREATE TABLE outbox (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            chave_unica TEXT NOT NULL UNIQUE,
            agente_id TEXT NOT NULL,
            mensagem TEXT NOT NULL,
            status TEXT NOT NULL
        );
        """
    )
    return conn


# =======================================================================================
# 2. ENTRADA BLINDADA NA INBOX (ESCUDO CONTRA WEBHOOK REPETIDO)
# =======================================================================================
def colocar_evento_na_inbox(
    conn: sqlite3.Connection,
    *,
    chave_unica: str,
    agente_id: str,
    tipo_evento: str,
    dados: str,
    geracao_esperada: int | None = None,
) -> bool:
    """
    Repare no `INSERT OR IGNORE`:
    Se o gateway de pagamento mandar `chave_unica = "webhook-pix-999"` duas vezes,
    na 2ª vez o SQLite ignora silenciosamente (`rowcount == 0`) e retorna False!
    """
    cur = conn.execute(
        """
        INSERT OR IGNORE INTO inbox
            (chave_unica, agente_id, tipo_evento, dados, geracao_esperada, status)
        VALUES (?, ?, ?, ?, ?, 'PENDENTE')
        """,
        (chave_unica, agente_id, tipo_evento, dados, geracao_esperada),
    )
    conn.commit()
    return cur.rowcount == 1


# =======================================================================================
# 3. LEITURA E GRAVAÇÃO COM ESCUDO DE VERSÃO (OPTIMISTIC CONCURRENCY CONTROL — OCC)
# =======================================================================================
def ler_memoria(conn: sqlite3.Connection, agente_id: str) -> tuple[dict, int]:
    """
    Devolve (dicionario_da_memoria, versao_atual_no_banco).
    Se o agente ainda não existe no banco, devolve versao = 0.
    """
    row = conn.execute(
        "SELECT estado_json, versao FROM memoria WHERE agente_id = ?",
        (agente_id,),
    ).fetchone()
    if row is None:
        memoria_inicial = {
            "etapa": "INICIO",
            "geracao": 1,       # Toda vez que `etapa` mudar, vamos somar +1 aqui!
            "cobrancas_feitas": 0,
        }
        return memoria_inicial, 0
    return json.loads(row["estado_json"]), row["versao"]


def salvar_turno_com_escudo_occ(
    conn: sqlite3.Connection,
    *,
    evento_inbox_id: int | None,
    agente_id: str,
    nova_memoria: dict,
    versao_que_eu_li: int,
    mensagem_outbox: str | None = None,
    novo_timer: tuple[int, str, str] | None = None,
) -> int:
    """
    OLHE COM ATENÇÃO AS LINHAS DO `UPDATE memoria`:
      `WHERE agente_id = ? AND versao = ?`

    Imagine que Worker A e Worker B leram `versao_que_eu_li = 1`.
      - Worker A chega primeiro: `WHERE versao = 1` acha 1 linha -> grava e muda `versao` para 2!
      - Worker B chega depois:   `WHERE versao = 1` acha 0 linhas (pois no banco já é 2)!
        `cur.rowcount == 0` -> Disparamos `ConflitoDeConcorrenciaError` e fazemos `ROLLBACK`!
        Assim o Worker B é IMPEDIDO de apagar o trabalho do Worker A e de enviar Outbox errada!
    """
    nova_versao = versao_que_eu_li + 1
    json_str = json.dumps(nova_memoria, ensure_ascii=False)

    try:
        conn.execute("BEGIN IMMEDIATE")

        if versao_que_eu_li == 0:
            try:
                conn.execute(
                    "INSERT INTO memoria (agente_id, estado_json, versao) VALUES (?, ?, 1)",
                    (agente_id, json_str),
                )
            except sqlite3.IntegrityError as exc:
                raise ConflitoDeConcorrenciaError("Outro worker criou a ficha no mesmo instante!") from exc
        else:
            cur = conn.execute(
                """
                UPDATE memoria
                SET estado_json = ?, versao = ?
                WHERE agente_id = ? AND versao = ?
                """,
                (json_str, nova_versao, agente_id, versao_que_eu_li),
            )
            if cur.rowcount == 0:
                raise ConflitoDeConcorrenciaError(
                    f"BLOQUEADO! Eu li a versão {versao_que_eu_li}, mas outro Worker já salvou uma versão mais nova!"
                )

        if evento_inbox_id is not None:
            conn.execute("UPDATE inbox SET status = 'PROCESSADO' WHERE id = ?", (evento_inbox_id,))

        if novo_timer is not None:
            geracao_timer, motivo, acordar_em = novo_timer
            conn.execute(
                """
                INSERT INTO timers (agente_id, geracao_esperada, motivo, acordar_em, status)
                VALUES (?, ?, ?, ?, 'AGENDADO')
                """,
                (agente_id, geracao_timer, motivo, acordar_em),
            )

        if mensagem_outbox is not None:
            chave_outbox = f"outbox:evt:{evento_inbox_id or nova_versao}"
            conn.execute(
                """
                INSERT OR IGNORE INTO outbox (chave_unica, agente_id, mensagem, status)
                VALUES (?, ?, ?, 'AGUARDANDO_ENVIO')
                """,
                (chave_outbox, agente_id, mensagem_outbox),
            )

        conn.commit()
        return nova_versao
    except Exception:
        conn.rollback()  # Desfaz TUDO (memória, timer e outbox) se deu conflito!
        raise


# =======================================================================================
# 4. O WORKER COM WAKEUP GATE (CONTRA TIMER ZUMBI) + GUARDRAIL (CONTRA LOOP INFINITO)
# =======================================================================================
MAX_COBRANCAS_POR_ETAPA = 2


def worker_blindado_processar_proximo(conn: sqlite3.Connection) -> None:
    evt = conn.execute("SELECT * FROM inbox WHERE status = 'PENDENTE' ORDER BY id ASC LIMIT 1").fetchone()
    if evt is None:
        return

    agente_id = evt["agente_id"]
    tipo = evt["tipo_evento"]
    geracao_do_evento = evt["geracao_esperada"]

    memoria, versao_lida = ler_memoria(conn, agente_id)

    # -----------------------------------------------------------------------------------
    # 🛡️ ESCUDO 3 (WAKEUP GATE): CAÇADOR DE "TIMERS ZUMBIS"!
    # Antes mesmo de chamar o LLM, olhamos se o timer pertence à etapa atual (`geracao`).
    # -----------------------------------------------------------------------------------
    if geracao_do_evento is not None and geracao_do_evento != memoria["geracao"]:
        conn.execute("UPDATE inbox SET status = 'DESCARTADO_ZUMBI' WHERE id = ?", (evt["id"],))
        conn.commit()
        print(
            f"  🛡️ [Wakeup Gate] TIMER ZUMBI BLOQUEADO! O timer era da geração {geracao_do_evento} "
            f"(quando aguardava Pix), mas o pedido já está na geração {memoria['geracao']} "
            f"(etapa='{memoria['etapa']}'). Zero tokens gastos e cliente não foi incomodado!"
        )
        return

    # -----------------------------------------------------------------------------------
    # CÉREBRO DO AGENTE (SIMULADO)
    # -----------------------------------------------------------------------------------
    mensagem = None
    pedir_novo_timer = False

    if tipo == "PEDIDO_CRIADO":
        memoria["etapa"] = "AGUARDANDO_PIX"
        memoria["geracao"] += 1  # Geração sobe para 2
        memoria["cobrancas_feitas"] = 0
        mensagem = "Pedido criado! Aguardando seu Pix."
        pedir_novo_timer = True

    elif tipo == "TIMER_VENCEU":
        memoria["cobrancas_feitas"] += 1
        mensagem = f"Lembrete #{memoria['cobrancas_feitas']}: seu Pix segue em aberto!"
        pedir_novo_timer = True  # Repare: o Agente SEMPRE pede mais um timer aqui!

    elif tipo == "PIX_PAGO":
        memoria["etapa"] = "PAGO_SEPARANDO_ENVIO"
        memoria["geracao"] += 1  # Geração sobe! Qualquer timer antigo de cobrança vira ZUMBI!
        memoria["cobrancas_feitas"] = 0
        mensagem = "Pagamento Pix confirmado! Já estamos separando seu Notebook."
        pedir_novo_timer = False

    # -----------------------------------------------------------------------------------
    # 🛡️ ESCUDO 4 (GUARDRAIL DE CÓDIGO): CORTA O LOOP INFINITO DO AGENTE!
    # Mesmo que o Agente (`pedir_novo_timer = True`) queira agendar para sempre,
    # o Worker verifica se já atingiu `MAX_COBRANCAS_POR_ETAPA = 2`!
    # -----------------------------------------------------------------------------------
    timer_para_gravar = None
    if pedir_novo_timer:
        if memoria["cobrancas_feitas"] >= MAX_COBRANCAS_POR_ETAPA:
            print(
                f"  🛡️ [Guardrail] Agente pediu mais um timer, mas já fez {memoria['cobrancas_feitas']} "
                f"cobranças (limite={MAX_COBRANCAS_POR_ETAPA}). Novo timer NEGADO para evitar spam!"
            )
        else:
            timer_para_gravar = (memoria["geracao"], "Cobrar Pix pendente", "12:15:00")

    nova_versao = salvar_turno_com_escudo_occ(
        conn,
        evento_inbox_id=evt["id"],
        agente_id=agente_id,
        nova_memoria=memoria,
        versao_que_eu_li=versao_lida,
        mensagem_outbox=mensagem,
        novo_timer=timer_para_gravar,
    )
    print(
        f"  ✅ [Worker] Evento '{tipo}' processado -> etapa='{memoria['etapa']}', "
        f"geracao={memoria['geracao']}, versao={nova_versao}"
    )


# =======================================================================================
# DEMONSTRAÇÃO DOS 4 DESASTRES SENDO BLOQUEADOS UM POR UM!
# =======================================================================================
def demonstrar_os_4_desastres() -> None:
    conn = criar_banco_blindado()

    print("=" * 88)
    print("TESTE 1: WEBHOOK DUPLICADO NA PORTA DA INBOX (IDEMPOTÊNCIA)")
    print("=" * 88)
    aceito_1 = colocar_evento_na_inbox(
        conn,
        chave_unica="webhook-site-001",
        agente_id="pedido:101",
        tipo_evento="PEDIDO_CRIADO",
        dados="Notebook R$ 5.000",
    )
    aceito_2 = colocar_evento_na_inbox(
        conn,
        chave_unica="webhook-site-001",  # <-- Exatamente a mesma chave reenviada pela rede!
        agente_id="pedido:101",
        tipo_evento="PEDIDO_CRIADO",
        dados="Notebook R$ 5.000",
    )
    print(f"  1º envio aceito? {aceito_1}")
    print(f"  2º envio repetido aceito? {aceito_2}  <-- 🛡️ Bloqueado na porta sem acordar o Agente!")
    worker_blindado_processar_proximo(conn)

    print("\n" + "=" * 88)
    print("TESTE 2: GUARDRAIL CORTANDO O LOOP INFINITO DE TIMERS")
    print("=" * 88)
    geracao_aguardando_pix = ler_memoria(conn, "pedido:101")[0]["geracao"]
    # Simulamos o 1º timer vencendo e depois o 2º timer vencendo:
    colocar_evento_na_inbox(
        conn,
        chave_unica="timer-disparo-1",
        agente_id="pedido:101",
        tipo_evento="TIMER_VENCEU",
        dados="1ª cobrança",
        geracao_esperada=geracao_aguardando_pix,
    )
    worker_blindado_processar_proximo(conn)

    colocar_evento_na_inbox(
        conn,
        chave_unica="timer-disparo-2",
        agente_id="pedido:101",
        tipo_evento="TIMER_VENCEU",
        dados="2ª cobrança",
        geracao_esperada=geracao_aguardando_pix,
    )
    worker_blindado_processar_proximo(conn)

    print("\n" + "=" * 88)
    print("TESTE 3: DOIS WORKERS AO MESMO TEMPO (RACE CONDITION vs ESCUDO DE VERSÃO OCC)")
    print("=" * 88)
    # Worker A e Worker B leem a ficha no MESMO milissegundo (ambos veem a mesma `versao`)!
    mem_worker_a, versao_a = ler_memoria(conn, "pedido:101")
    mem_worker_b, versao_b = ler_memoria(conn, "pedido:101")
    print(f"  👀 Worker A leu versao={versao_a} | Worker B também leu versao={versao_b}")

    # Worker A termina primeiro (cliente avisou no chat que vai pagar) e salva!
    mem_worker_a["observacao"] = "Cliente disse no chat que já abriu o app do banco"
    nova_v = salvar_turno_com_escudo_occ(
        conn,
        evento_inbox_id=None,
        agente_id="pedido:101",
        nova_memoria=mem_worker_a,
        versao_que_eu_li=versao_a,
    )
    print(f"  ✅ Worker A salvou primeiro -> banco subiu para versao={nova_v}")

    # Agora Worker B termina atrasado tentando salvar por cima usando a `versao_b` velha!
    try:
        mem_worker_b["observacao"] = "Dado velho do Worker B que apagaria o Worker A!"
        salvar_turno_com_escudo_occ(
            conn,
            evento_inbox_id=None,
            agente_id="pedido:101",
            nova_memoria=mem_worker_b,
            versao_que_eu_li=versao_b,
            mensagem_outbox="Mensagem errada do Worker B!",
        )
    except ConflitoDeConcorrenciaError as erro:
        print(f"  🛡️ Worker B impedido pelo banco -> {erro}")

    print("\n" + "=" * 88)
    print("TESTE 4: CLIENTE PAGA O PIX E UM 'TIMER ZUMBI' ATRASADO TENTA COBRÁ-LO!")
    print("=" * 88)
    # 1) Chega confirmação do Pix Pago!
    colocar_evento_na_inbox(
        conn,
        chave_unica="webhook-banco-pix-pago",
        agente_id="pedido:101",
        tipo_evento="PIX_PAGO",
        dados="Comprovante E2E998877",
    )
    # 2) Mas um timer antigo da época em que aguardava Pix (`geracao_aguardando_pix`) cai na fila!
    colocar_evento_na_inbox(
        conn,
        chave_unica="timer-zumbi-atrasado",
        agente_id="pedido:101",
        tipo_evento="TIMER_VENCEU",
        dados="Cobrar Pix (atrasado)",
        geracao_esperada=geracao_aguardando_pix,
    )
    # Processa primeiro o Pix Pago (a geração sobe!):
    worker_blindado_processar_proximo(conn)
    # Agora tenta processar o Timer Zumbi que veio logo atrás:
    worker_blindado_processar_proximo(conn)

    print("\n" + "=" * 88)
    print("📨 MENSAGENS QUE REALMENTE SAÍRAM NA OUTBOX PARA O WHATSAPP DO CLIENTE:")
    print("=" * 88)
    for m in conn.execute("SELECT id, mensagem FROM outbox ORDER BY id ASC"):
        print(f"  [{m['id']}] {m['mensagem']}")
    print("  (Repare: ZERO mensagens duplicadas, ZERO mensagem fantasma do Worker B e ZERO cobrança após pagar!)")


if __name__ == "__main__":
    demonstrar_os_4_desastres()
