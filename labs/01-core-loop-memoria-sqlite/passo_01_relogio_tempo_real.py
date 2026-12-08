#!/usr/bin/env python3
"""
=========================================================================================
PASSO 01 — COMO O DESPERTADOR FUNCIONA SOZINHO EM TEMPO REAL (SEM INTERVENÇÃO HUMANA!)
=========================================================================================

A PERGUNTA DE OURO DA ENGENHARIA:
  "Se o Agente está dormindo e desligado... QUEM fica olhando o relógio para saber que
   passaram os 15 minutos (ou neste teste real, 5 segundos) sem nenhum humano apertar botão?"

A RESPOSTA:
  Existe SIM **UM ÚNICO processo leve de infraestrutura** sempre ligado no servidor
  (chamado **Runtime Loop / Scheduler Daemon**).

  MAS ENTÃO QUAL É A DIFERENÇA PARA UM AGENTE EM `while True`?!
  Olhe a diferença brutal de escala e custo:

    ❌ JEITO ERRADO (1 loop por Agente / IA rodando à toa):
       10.000 clientes = 10.000 processos/threads abertos chamando LLM ou APIs:
       "Já pagou? Não." -> gasta RAM, conexões e milhares de dólares em tokens!

    ✅ JEITO CERTO (1 "Porteiro Noturno" vigiando a gaveta de 10.000 Agentes dormindo):
       Os 10.000 Agentes estão CONGELADOS no banco (0 RAM, 0 tokens).
       Apenas 1 loop minúsculo em `asyncio` pergunta ao índice do banco:
         `SELECT * FROM timers WHERE status = 'AGENDADO' AND acordar_em <= AGORA`
       - Se não venceu nada (99,9% do tempo): a query leva 0,1 milissegundo, gasta ZERO tokens
         de IA, e o sistema operacional coloca esse porteiro para dormir (`asyncio.sleep(1)`).
       - No segundo exato em que um timer vence: o porteiro joga o aviso na `inbox` e o
         Worker acorda APENAS aquele 1 agente específico por 2 segundos!

NESTE ARQUIVO:
  Vamos rodar o relógio DE VERDADE (tempo real do seu computador, sem simular relógio!).
  O agente vai agendar um retorno para daqui a **5 segundos reais**.
  Você vai ver o "Porteiro" vigiando o relógio segundo a segundo sem você tocar no teclado,
  e no 5º segundo ele vai acordar o agente sozinho!

COMO EXECUTAR:
    python3 labs/01-core-loop-memoria-sqlite/passo_01_relogio_tempo_real.py
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
from datetime import datetime, timedelta


def criar_banco() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE inbox (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            agente_id TEXT NOT NULL,
            tipo_evento TEXT NOT NULL,
            dados TEXT NOT NULL,
            status TEXT NOT NULL
        );

        CREATE TABLE memoria (
            agente_id TEXT PRIMARY KEY,
            estado_json TEXT NOT NULL
        );

        -- Índice em (status, acordar_em): é isso que permite checar 1 MILHÃO de timers
        -- em menos de 0,5 milissegundo sem varrer a tabela inteira!
        CREATE TABLE timers (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            agente_id TEXT NOT NULL,
            motivo TEXT NOT NULL,
            acordar_em TEXT NOT NULL,
            status TEXT NOT NULL
        );
        CREATE INDEX idx_timers_vencimento ON timers (status, acordar_em);

        CREATE TABLE outbox (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            agente_id TEXT NOT NULL,
            mensagem TEXT NOT NULL,
            status TEXT NOT NULL
        );
        """
    )
    return conn


# =======================================================================================
# O CÉREBRO DO AGENTE (SÓ É CHAMADO QUANDO REALMENTE HÁ TRABALHO!)
# =======================================================================================
def cerebro_do_agente(memoria: dict, tipo_evento: str, dados: str) -> dict:
    """
    Repare nos logs do terminal: esta função (onde ficaria o LLM caro!) NÃO RODA
    durante os segundos de espera! Ela só roda 2 vezes em todo o programa:
      - 1ª vez: no segundo 0 (quando chega o pedido)
      - 2ª vez: no segundo 5 (quando o despertador toca sozinho!)
    """
    print(f"      🧠 [LLM / Cérebro do Agente CHAMADO!] Gastando tokens agora para '{tipo_evento}'...")

    if tipo_evento == "PEDIDO_CRIADO":
        return {
            "nova_memoria": {"etapa": "AGUARDANDO_PIX", "tentativas": 0},
            "mensagem_outbox": "Pedido recebido! Vou verificar seu Pix automaticamente daqui a 5 segundos.",
            "agendar_segundos": 5,  # <-- 5 segundos REAIS no relógio do seu Linux!
            "motivo_timer": "Checar pagamento Pix após 5s",
        }

    if tipo_evento == "TIMER_VENCEU":
        tentativas = memoria["tentativas"] + 1
        return {
            "nova_memoria": {"etapa": "COBRANCA_ENVIADA", "tentativas": tentativas},
            "mensagem_outbox": "Passaram 5 segundos reais e o Pix ainda não caiu! Posso te ajudar?",
            "agendar_segundos": None,  # Encerra o acompanhamento neste exemplo
            "motivo_timer": None,
        }

    return {"nova_memoria": memoria, "mensagem_outbox": None, "agendar_segundos": None, "motivo_timer": None}


# =======================================================================================
# AS 3 TAREFAS RÁPIDAS QUE O "PORTEIRO" (DAEMON) EXECUTA A CADA BATIDA DO RELÓGIO
# =======================================================================================
def passo_1_checar_despertadores(conn: sqlite3.Connection, agora_iso: str) -> int:
    """Olha no índice SQL se algum timer tem `acordar_em <= agora`. Custo: ~0,1ms, 0 tokens."""
    vencidos = conn.execute(
        "SELECT * FROM timers WHERE status = 'AGENDADO' AND acordar_em <= ?",
        (agora_iso,),
    ).fetchall()

    with conn:
        for t in vencidos:
            print(f"   ⏰ [Despertador] BINGO! Timer #{t['id']} ({t['agente_id']}) venceu! Movendo para INBOX...")
            conn.execute("UPDATE timers SET status = 'DISPARADO' WHERE id = ?", (t["id"],))
            conn.execute(
                "INSERT INTO inbox (agente_id, tipo_evento, dados, status) VALUES (?, 'TIMER_VENCEU', ?, 'PENDENTE')",
                (t["agente_id"], t["motivo"]),
            )
    return len(vencidos)


def passo_2_processar_inbox(conn: sqlite3.Connection, agora: datetime) -> int:
    """Se houver evento PENDENTE na Inbox, acorda o agente correspondente. Se não houver, retorna na hora."""
    pendentes = conn.execute("SELECT * FROM inbox WHERE status = 'PENDENTE' ORDER BY id ASC").fetchall()

    for evt in pendentes:
        agente_id = evt["agente_id"]
        linha_mem = conn.execute("SELECT estado_json FROM memoria WHERE agente_id = ?", (agente_id,)).fetchone()
        mem_atual = json.loads(linha_mem["estado_json"]) if linha_mem else {}

        # Só aqui gastamos IA/LLM!
        decisao = cerebro_do_agente(mem_atual, evt["tipo_evento"], evt["dados"])

        with conn:
            conn.execute(
                """
                INSERT INTO memoria (agente_id, estado_json) VALUES (?, ?)
                ON CONFLICT(agente_id) DO UPDATE SET estado_json = excluded.estado_json
                """,
                (agente_id, json.dumps(decisao["nova_memoria"], ensure_ascii=False)),
            )
            conn.execute("UPDATE inbox SET status = 'PROCESSADO' WHERE id = ?", (evt["id"],))

            if decisao["agendar_segundos"] is not None:
                acordar_em = (agora + timedelta(seconds=decisao["agendar_segundos"])).isoformat()
                conn.execute(
                    "INSERT INTO timers (agente_id, motivo, acordar_em, status) VALUES (?, ?, ?, 'AGENDADO')",
                    (agente_id, decisao["motivo_timer"], acordar_em),
                )
                print(f"      📅 [Timer Gravado] Agente '{agente_id}' pediu para acordar em {acordar_em[11:19]} e DORMIU.")

            if decisao["mensagem_outbox"] is not None:
                conn.execute(
                    "INSERT INTO outbox (agente_id, mensagem, status) VALUES (?, ?, 'AGUARDANDO_ENVIO')",
                    (agente_id, decisao["mensagem_outbox"]),
                )

    return len(pendentes)


def passo_3_enviar_outbox(conn: sqlite3.Connection) -> int:
    """Entrega mensagens pendentes da Outbox."""
    msgs = conn.execute("SELECT * FROM outbox WHERE status = 'AGUARDANDO_ENVIO'").fetchall()
    with conn:
        for m in msgs:
            print(f"      📨 [Outbox Enviada] -> \"{m['mensagem']}\"")
            conn.execute("UPDATE outbox SET status = 'ENVIADA' WHERE id = ?", (m["id"],))
    return len(msgs)


# =======================================================================================
# O DAEMON DE INFRAESTRUTURA ("PORTEIRO NOTURNO") RODANDO SOZINHO EM BACKGROUND!
# =======================================================================================
async def loop_do_servidor_always_on(conn: sqlite3.Connection) -> None:
    """
    Em produção, esta função fica rodando como um serviço em background (ex: container Docker
    com systemd/Kubernetes, Celery Beat, ou o próprio servidor do Temporal).

    Repare como nos segundos 1, 2, 3 e 4 NENHUM humano faz nada e NENHUM LLM é chamado!
    *(Para este laboratório não travar seu terminal para sempre, encerramos o loop assim
      que não houver mais nada pendente nem nenhum timer futuro agendado.)*
    """
    print("=" * 88)
    print("🚀 SERVIDOR INICIADO! O 'Porteiro' está vigiando o relógio em tempo real (1 tick/seg)")
    print("=" * 88)

    tick = 0
    while True:
        tick += 1
        agora = datetime.now()
        agora_iso = agora.isoformat()
        hora_bonita = agora.strftime("%H:%M:%S")

        print(f"\n⏱️  [Tick #{tick} — Relógio Real: {hora_bonita}] Porteiro checando tabelas...")

        timers_disparados = passo_1_checar_despertadores(conn, agora_iso)
        eventos_processados = passo_2_processar_inbox(conn, agora)
        mensagens_enviadas = passo_3_enviar_outbox(conn)

        if timers_disparados == 0 and eventos_processados == 0 and mensagens_enviadas == 0:
            # Veja isto: nada aconteceu neste segundo! Zero IA chamada, zero custo!
            proximo = conn.execute(
                "SELECT MIN(acordar_em) AS prox FROM timers WHERE status = 'AGENDADO'"
            ).fetchone()["prox"]
            print(
                f"   😴 Silêncio total (0 tokens gastos). Agente segue congelado no banco. "
                f"(Próximo alarme agendado para {proximo[11:19] if proximo else 'nenhum'})"
            )

        # Verifica se todo o trabalho da demonstração já acabou para encerrar o script de aula:
        ainda_tem_timer = conn.execute(
            "SELECT COUNT(*) AS c FROM timers WHERE status = 'AGENDADO'"
        ).fetchone()["c"]
        ainda_tem_inbox = conn.execute(
            "SELECT COUNT(*) AS c FROM inbox WHERE status = 'PENDENTE'"
        ).fetchone()["c"]

        if ainda_tem_timer == 0 and ainda_tem_inbox == 0:
            print("\n" + "=" * 88)
            print("✅ CICLO COMPLETO CONCLUÍDO SOZINHO! Nenhum timer restante; encerrando demonstração.")
            print("=" * 88)
            break

        # O sistema operacional suspende o processo por 1 segundo (0,0% de uso de CPU!)
        await asyncio.sleep(1.0)


async def main() -> None:
    conn = criar_banco()

    # Simulamos apenas a chegada inicial do pedido (como se um webhook tivesse batido na API FastAPI).
    # A partir daqui, TIRE A MÃO DO TECLADO: o loop faz todo o resto sozinho no tempo real!
    conn.execute(
        "INSERT INTO inbox (agente_id, tipo_evento, dados, status) VALUES (?, ?, ?, 'PENDENTE')",
        ("pedido:101", "PEDIDO_CRIADO", "Fone Bluetooth - R$ 300"),
    )
    conn.commit()

    await loop_do_servidor_always_on(conn)


if __name__ == "__main__":
    asyncio.run(main())
