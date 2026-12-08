# Lab 01: Entendendo o Motor Always-On Passo a Passo (Python + SQLite)

Este laboratório está dividido em **quatro scripts progressivos e 100% comentados em português**:

## Passo 00: O Ciclo das 4 Gavetas em Câmera Lenta
Arquivo: [passo_00_ciclo_basico.py](file:///home/gilson-russo/development/personal/estudo-agentes-always-on/labs/01-core-loop-memoria-sqlite/passo_00_ciclo_basico.py)

Tira uma **"foto" das 4 tabelas** (`inbox`, `memoria`, `timers`, `outbox`) em 5 momentos para enxergar visualmente os registros mudando.

```bash
python3 labs/01-core-loop-memoria-sqlite/passo_00_ciclo_basico.py
```

## Passo 01: O Relógio Rodando Sozinho em Tempo Real ("O Porteiro Noturno")
Arquivo: [passo_01_relogio_tempo_real.py](file:///home/gilson-russo/development/personal/estudo-agentes-always-on/labs/01-core-loop-memoria-sqlite/passo_01_relogio_tempo_real.py)

Mostra `asyncio` e o relógio real do Linux aguardando **5 segundos reais** com 0 gasto de IA e despertando o agente automaticamente no segundo exato.

```bash
python3 labs/01-core-loop-memoria-sqlite/passo_01_relogio_tempo_real.py
```

## Passo 02: Os 4 Desastres de Produção e Como Blindar as Gavetas
Arquivo: [passo_02_protecoes_producao.py](file:///home/gilson-russo/development/personal/estudo-agentes-always-on/labs/01-core-loop-memoria-sqlite/passo_02_protecoes_producao.py)

Continua a mesma história do Pedido Pix mostrando na prática os 4 bugs clássicos de produção (Webhook Duplicado, Loop Infinito, Dois Workers Brigando e Timer Zumbi cobrando quem já pagou) sendo bloqueados um a um.

```bash
python3 labs/01-core-loop-memoria-sqlite/passo_02_protecoes_producao.py
```

## Passo 03 (`run_lab01.py`): Consolidação Orientada a Objetos (SOLID)
Arquivo: [run_lab01.py](file:///home/gilson-russo/development/personal/estudo-agentes-always-on/labs/01-core-loop-memoria-sqlite/run_lab01.py)

Versão organizada em classes (`AlwaysOnSQLiteStore`, `GoalMonitorAgent`, `AlwaysOnWorker`, `OutboxDispatcher`) pronta para servir de esqueleto arquitetural.

```bash
python3 labs/01-core-loop-memoria-sqlite/run_lab01.py
```
