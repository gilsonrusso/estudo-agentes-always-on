#!/usr/bin/env python3
"""
=========================================================================================
PASSO 00 — ENTENDENDO O CICLO BÁSICO DO AGENTE "ALWAYS-ON" (PASSO A PASSO, SEM ATALHOS)
=========================================================================================

OBJETIVO DESTE ARQUIVO:
Ensinar, câmera lenta (quadro a quadro), como um agente parece estar "sempre ligado"
mesmo quando NÃO HÁ NENHUM PROCESSO DO AGENTE RODANDO entre um evento e outro.

ANALOGIA PARA GUARDAR NA CABEÇA:
Imagine um médico especialista que atende vários pacientes ao longo de meses.
O médico NÃO fica sentado na frente de um único paciente olhando para ele por 30 dias!
Em vez disso, existem 4 gavetas no consultório:

  1. GAVETA "INBOX" (Caixa de Entrada):
     A secretária coloca aqui qualquer novidade: "Paciente João mandou exame" ou
     "Deu a data do retorno de 7 dias do Paciente João".

  2. GAVETA "MEMÓRIA" (Prontuário do Paciente):
     Guarda a ficha completa de onde o tratamento do João parou na última consulta.

  3. GAVETA "TIMERS" (Agenda de Retornos Futuros):
     Quando o médico termina de atender o João hoje, ele anota na agenda:
     "Acordar-me sobre o João no dia 12 às 14h" — e VAI EMBORA DORMIR!

  4. GAVETA "OUTBOX" (Caixa de Saída de Mensagens):
     O médico deixa uma receita/mensagem escrita aqui para o mensageiro entregar no
     WhatsApp do João com segurança.

COMO EXECUTAR ESTE ARQUIVO E VER AS GAVETAS MUDANDO NO TERMINAL:
    python3 labs/01-core-loop-memoria-sqlite/passo_00_ciclo_basico.py
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta


# =======================================================================================
# FUNÇÃO AUXILIAR APENAS PARA MOSTRAR AS 4 TABELAS ("GAVETAS") NA TELA A CADA PASSO
# =======================================================================================
def mostrar_estado_do_banco(conn: sqlite3.Connection, titulo_do_momento: str) -> None:
    """Imprime na tela exatamente o que existe dentro das 4 tabelas naquele instante."""
    print("\n" + "=" * 88)
    print(f"📸 FOTO DO BANCO DE DADOS — {titulo_do_momento}")
    print("=" * 88)

    for nome_tabela in ("inbox", "memoria", "timers", "outbox"):
        linhas = conn.execute(f"SELECT * FROM {nome_tabela}").fetchall()
        print(f"\n  🗂️  Tabela [{nome_tabela.upper()}] ({len(linhas)} registro(s)):")
        if not linhas:
            print("      (vazia)")
        for linha in linhas:
            print(f"      {dict(linha)}")


# =======================================================================================
# PEÇA 1: O BANCO DE DADOS (AS 4 GAVETAS QUE SUSTENTAM TUDO)
# =======================================================================================
def criar_banco_em_memoria() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row

    conn.executescript(
        """
        -- GAVETA 1: INBOX (Fila de Entrada de Eventos)
        -- Tudo que acontece no mundo vira uma linha com status = 'PENDENTE'.
        CREATE TABLE inbox (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            agente_id TEXT NOT NULL,      -- Qual agente deve acordar? Ex: "pedido:101"
            tipo_evento TEXT NOT NULL,    -- O que aconteceu? Ex: "PEDIDO_CRIADO" ou "TIMER_VENCEU"
            dados TEXT NOT NULL,          -- Detalhes em texto/JSON
            status TEXT NOT NULL          -- 'PENDENTE' (ainda não lido) ou 'PROCESSADO' (já atendido)
        );

        -- GAVETA 2: MEMÓRIA (O Cérebro Congelado do Agente)
        -- Quando o worker termina, a memória do agente fica salva aqui enquanto ele "dorme".
        CREATE TABLE memoria (
            agente_id TEXT PRIMARY KEY,   -- Identificador único do agente (1 linha por objetivo/caso)
            estado_json TEXT NOT NULL     -- O que o agente lembra (etapa atual, quantas vezes cobrou, etc.)
        );

        -- GAVETA 3: TIMERS (O Despertador Futuro)
        -- O agente NÃO usa sleep()! Ele anota aqui a hora futura em que quer ser acordado.
        CREATE TABLE timers (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            agente_id TEXT NOT NULL,      -- Quem deve ser acordado quando der a hora?
            motivo TEXT NOT NULL,         -- Por que o agente pediu esse alarme? Ex: "Checar pagamento"
            acordar_em TEXT NOT NULL,     -- Horário exato do despertador (ex: "12:30:00")
            status TEXT NOT NULL          -- 'AGENDADO' ou 'DISPARADO'
        );

        -- GAVETA 4: OUTBOX (Caixa de Saída de Mensagens)
        -- Mensagens que o agente decidiu enviar ao usuário (WhatsApp/Slack/E-mail).
        CREATE TABLE outbox (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            agente_id TEXT NOT NULL,
            mensagem TEXT NOT NULL,
            status TEXT NOT NULL          -- 'AGUARDANDO_ENVIO' ou 'ENVIADA'
        );
        """
    )
    return conn


# =======================================================================================
# PEÇA 2: O AGENTE (O "MÉDICO" — ELE SÓ PENSA, NÃO MEXE EM FILA NEM FICA EM LOOP!)
# =======================================================================================
def executar_raciocinio_do_agente(
    memoria_atual: dict,
    tipo_evento: str,
    dados_evento: str,
) -> dict:
    """
    Repare como o Agente é SIMPLES:
      - ENTRADA: O que ele lembrava antes (`memoria_atual`) + O evento que acabou de chegar.
      - SAÍDA:   Um dicionário dizendo:
                   1) `nova_memoria`: o que ele quer guardar no cérebro antes de voltar a dormir;
                   2) `mensagem_usuario`: o que ele quer falar pro usuário (se quiser);
                   3) `agendar_timer_minutos`: daqui a quantos minutos ele quer ser acordado de novo.

    Num sistema real com IA, é EXATAMENTE AQUI DENTRO que você chama o LLM / LangGraph!
    """
    # CASO A: Chegou um pedido novo que aguarda confirmação de pagamento Pix
    if tipo_evento == "PEDIDO_CRIADO":
        nova_memoria = {
            "etapa": "AGUARDANDO_PAGAMENTO",
            "vezes_que_verifiquei": 0,
            "historico": [f"Recebi o pedido ({dados_evento}). Vou checar em 15 minutos."],
        }
        return {
            "nova_memoria": nova_memoria,
            "mensagem_usuario": "Olá! Recebi seu pedido. Se o Pix não cair em 15 min, venho te avisar!",
            "agendar_timer_minutos": 15,
            "motivo_timer": "Verificar se o cliente já pagou o Pix",
        }

    # CASO B: O próprio despertador que o agente agendou antes acabou de tocar!
    if tipo_evento == "TIMER_VENCEU":
        vezes = memoria_atual["vezes_que_verifiquei"] + 1
        historico = list(memoria_atual["historico"])
        historico.append(f"Acordei pelo timer pela {vezes}ª vez ({dados_evento}). Pagamento ainda pendente.")

        nova_memoria = {
            "etapa": "AGUARDANDO_PAGAMENTO",
            "vezes_que_verifiquei": vezes,
            "historico": historico,
        }
        return {
            "nova_memoria": nova_memoria,
            "mensagem_usuario": f"Oi! Passaram 15 min (checagem #{vezes}) e seu Pix ainda está pendente. Precisa do código copia-e-cola?",
            "agendar_timer_minutos": None,  # Não queremos agendar outro alarme neste exemplo simples
            "motivo_timer": None,
        }

    return {
        "nova_memoria": memoria_atual,
        "mensagem_usuario": None,
        "agendar_timer_minutos": None,
        "motivo_timer": None,
    }


# =======================================================================================
# PEÇA 3: O WORKER (O OPERÁRIO QUE TIRA 1 ITEM DA INBOX, CHAMA O AGENTE E GRAVA TUDO)
# =======================================================================================
def worker_processar_um_evento(conn: sqlite3.Connection, relogio_atual: datetime) -> None:
    """
    Passo a passo exato do que o Worker faz quando vê algo na INBOX:
      1. Pega 1 evento 'PENDENTE' na tabela `inbox`.
      2. Busca a memória congelada daquele `agente_id` na tabela `memoria`.
      3. Chama `executar_raciocinio_do_agente(...)`.
      4. Em UMA ÚNICA TRANSAÇÃO:
           - Salva a nova memória;
           - Marca o evento da `inbox` como 'PROCESSADO';
           - Se o agente pediu despertador, grava na tabela `timers`;
           - Se o agente escreveu mensagem pro usuário, grava na tabela `outbox`.
      5. FIM! O Worker termina e o agente volta a NÃO EXISTIR na memória RAM!
    """
    evento = conn.execute(
        "SELECT * FROM inbox WHERE status = 'PENDENTE' ORDER BY id ASC LIMIT 1"
    ).fetchone()

    if evento is None:
        print("  [Worker] Inbox vazia. Nada para fazer.")
        return

    agente_id = evento["agente_id"]
    print(f"\n⚙️  [Worker] Acordei para atender '{agente_id}' por causa do evento '{evento['tipo_evento']}'!")

    # 1. Carrega a memória salva anteriormente (ou cria um dicionário vazio se for a 1ª vez)
    linha_mem = conn.execute(
        "SELECT estado_json FROM memoria WHERE agente_id = ?", (agente_id,)
    ).fetchone()
    memoria_atual = json.loads(linha_mem["estado_json"]) if linha_mem else {}

    # 2. Chama o cérebro do Agente
    decisao = executar_raciocinio_do_agente(
        memoria_atual=memoria_atual,
        tipo_evento=evento["tipo_evento"],
        dados_evento=evento["dados"],
    )

    # 3. Grava TUDO junto no banco (Transação Atômica: ou grava tudo, ou não grava nada!)
    with conn:
        # 3a. Salva/atualiza a memória congelada do agente
        conn.execute(
            """
            INSERT INTO memoria (agente_id, estado_json)
            VALUES (?, ?)
            ON CONFLICT(agente_id) DO UPDATE SET estado_json = excluded.estado_json
            """,
            (agente_id, json.dumps(decisao["nova_memoria"], ensure_ascii=False)),
        )

        # 3b. Marca que o evento da Inbox já foi atendido
        conn.execute("UPDATE inbox SET status = 'PROCESSADO' WHERE id = ?", (evento["id"],))

        # 3c. Se o agente pediu para ser acordado no futuro, anota na tabela `timers`
        if decisao["agendar_timer_minutos"] is not None:
            horario_despertar = relogio_atual + timedelta(minutes=decisao["agendar_timer_minutos"])
            conn.execute(
                """
                INSERT INTO timers (agente_id, motivo, acordar_em, status)
                VALUES (?, ?, ?, 'AGENDADO')
                """,
                (agente_id, decisao["motivo_timer"], horario_despertar.strftime("%H:%M:%S")),
            )

        # 3d. Se o agente escreveu resposta ao usuário, coloca na `outbox`
        if decisao["mensagem_usuario"] is not None:
            conn.execute(
                """
                INSERT INTO outbox (agente_id, mensagem, status)
                VALUES (?, ?, 'AGUARDANDO_ENVIO')
                """,
                (agente_id, decisao["mensagem_usuario"]),
            )

    print(f"💤 [Worker] Memória salva! O agente '{agente_id}' voltou a DORMIR (0% de CPU e 0 tokens agora).")


# =======================================================================================
# PEÇA 4: O DESPERTADOR DE TIMERS (O ELO QUE FECHA O CICLO!)
# =======================================================================================
def verificar_timers_vencidos(conn: sqlite3.Connection, relogio_atual: datetime) -> None:
    """
    AQUI ESTÁ O GRANDE SEGREDO QUE MUITA GENTE NÃO ENTENDE DE PRIMEIRA:
    O que acontece quando dá a hora de um Timer (ex: passaram os 15 minutos)?

    O Despertador NÃO chama o Agente diretamente!
    Ele apenas:
      1. Marca o timer como 'DISPARADO' na tabela `timers`;
      2. Coloca uma NOVA CARTA na tabela `inbox` com tipo_evento = 'TIMER_VENCEU'!

    Por que fazer assim?
    Porque para o Worker, "mensagem de usuário", "webhook externo" ou "timer vencido"
    são TODOS tratados exatamente do mesmo jeito: como um evento na INBOX!
    """
    hora_str = relogio_atual.strftime("%H:%M:%S")
    timers_vencidos = conn.execute(
        "SELECT * FROM timers WHERE status = 'AGENDADO' AND acordar_em <= ?",
        (hora_str,),
    ).fetchall()

    with conn:
        for t in timers_vencidos:
            print(
                f"\n⏰ [Despertador {hora_str}] O timer #{t['id']} de '{t['agente_id']}' VENCEU! "
                f"Jogando aviso na INBOX..."
            )
            conn.execute("UPDATE timers SET status = 'DISPARADO' WHERE id = ?", (t["id"],))
            conn.execute(
                """
                INSERT INTO inbox (agente_id, tipo_evento, dados, status)
                VALUES (?, 'TIMER_VENCEU', ?, 'PENDENTE')
                """,
                (t["agente_id"], t["motivo"]),
            )


# =======================================================================================
# PEÇA 5: O MENSAGEIRO DA OUTBOX (ENTREGA AS MENSAGENS AO MUNDO EXTERNO)
# =======================================================================================
def despachar_outbox(conn: sqlite3.Connection) -> None:
    pendentes = conn.execute(
        "SELECT * FROM outbox WHERE status = 'AGUARDANDO_ENVIO'"
    ).fetchall()
    with conn:
        for msg in pendentes:
            print(f"\n📨 [Outbox -> WhatsApp do Cliente] Enviando para ({msg['agente_id']}): \"{msg['mensagem']}\"")
            conn.execute("UPDATE outbox SET status = 'ENVIADA' WHERE id = ?", (msg["id"],))


# =======================================================================================
# SIMULAÇÃO EM CÂMERA LENTA (OS 5 MOMENTOS NO TEMPO)
# =======================================================================================
def rodar_aula_passo_a_passo() -> None:
    conn = criar_banco_em_memoria()
    relogio = datetime(2026, 12, 5, 12, 0, 0)  # Começamos ao meio-dia (12:00:00)

    # -----------------------------------------------------------------------------------
    # MOMENTO 1 (12:00:00): O cliente acabou de fazer um pedido no site!
    # A API do site APENAS insere uma linha na tabela `inbox`. Mais nada!
    # -----------------------------------------------------------------------------------
    conn.execute(
        "INSERT INTO inbox (agente_id, tipo_evento, dados, status) VALUES (?, ?, ?, 'PENDENTE')",
        ("pedido:101", "PEDIDO_CRIADO", "Notebook Gamer - R$ 5.000 via Pix"),
    )
    conn.commit()
    mostrar_estado_do_banco(conn, "MOMENTO 1 (12:00:00) — Evento caiu na INBOX (Agente ainda nem nasceu)")

    # -----------------------------------------------------------------------------------
    # MOMENTO 2 (12:00:01): O Worker vê o item pendente na INBOX, roda o Agente e dorme!
    # Repare na foto do banco depois disso:
    #   - `inbox` virou 'PROCESSADO'
    #   - `memoria` agora guarda que está em 'AGUARDANDO_PAGAMENTO'
    #   - `timers` ganhou um alarme para '12:15:00'
    #   - `outbox` ganhou a primeira mensagem de boas-vindas!
    # -----------------------------------------------------------------------------------
    worker_processar_um_evento(conn, relogio)
    mostrar_estado_do_banco(conn, "MOMENTO 2 (12:00:01) — Worker rodou o Agente, agendou Timer p/ 12:15 e DORMIU")

    # -----------------------------------------------------------------------------------
    # MOMENTO 3 (12:00:02): O Dispatcher entrega a mensagem da Outbox no WhatsApp
    # -----------------------------------------------------------------------------------
    despachar_outbox(conn)
    mostrar_estado_do_banco(conn, "MOMENTO 3 (12:00:02) — Outbox enviada! Entre 12:00 e 12:15 NADA RODA!")

    # -----------------------------------------------------------------------------------
    # MOMENTO 4 (12:15:00 — 15 MINUTOS DEPOIS!):
    # Durante 15 minutos inteiros, o Agente NÃO consumiu RAM, CPU nem LLM!
    # Agora deu 12:15:00. O Despertador vê que `acordar_em <= 12:15:00` e joga na INBOX!
    # -----------------------------------------------------------------------------------
    relogio_15_min_depois = relogio + timedelta(minutes=15)
    verificar_timers_vencidos(conn, relogio_15_min_depois)
    mostrar_estado_do_banco(conn, "MOMENTO 4 (12:15:00) — Timer venceu e virou um NOVO evento PENDENTE na INBOX!")

    # -----------------------------------------------------------------------------------
    # MOMENTO 5 (12:15:01): O Worker vê o novo evento na INBOX, recarrega a memória das
    # 12:00, lembra que já tinha atendido esse pedido, cobra o Pix e envia na Outbox!
    # -----------------------------------------------------------------------------------
    worker_processar_um_evento(conn, relogio_15_min_depois)
    despachar_outbox(conn)
    mostrar_estado_do_banco(conn, "MOMENTO 5 (12:15:01) — Agente acordou, lembrou de tudo, cobrou o Pix e voltou a dormir!")


if __name__ == "__main__":
    rodar_aula_passo_a_passo()
