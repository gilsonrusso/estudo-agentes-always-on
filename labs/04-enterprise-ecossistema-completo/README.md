# Lab 04: Ecossistema Enterprise Completo (Kafka + Temporal + IA + PostgreSQL + RabbitMQ)

Este laboratório demonstra um **cenário real de grande varejista / logística** onde as **5 tecnologias** trabalham juntas em produção, **sem sobreposição de responsabilidades**:

```mermaid
flowchart LR
    TR["Transportadora / Checkout"] -->|"1. Evento Global"| KF[["Apache Kafka (9094)<br/>Tópico: logistica.eventos"]]
    KF -->|"Grupo 1: BI"| BI["Time de Analytics<br/>(Lê sem apagar!)"]
    KF -->|"Grupo 2: Bridge"| TMP["Temporal Server (8088)<br/>Entity Workflow por Pedido"]
    TMP -->|"3. Activity"| IA["Ollama IA (qwen3.5:4b)<br/>Decide ação e canal"]
    IA <-->|"4. OCC + Outbox"| PG[("PostgreSQL 16 (5435)<br/>Memória + Outbox ACID")]
    PG -->|"5. Outbox Relay"| RMQ[["RabbitMQ (15675)<br/>Topic Exchange: notificacoes.topic"]]
    RMQ -->|"canal.whatsapp"| QW["Fila WhatsApp Urgente"]
    RMQ -->|"canal.email"| QE["Fila E-mail"]
    RMQ -->|"canal.#"| QA["Fila Auditoria (Visível na UI!)"]
```

## Por que cada peça existe aqui?
1. **Apache Kafka (`localhost:9094`):** *Event Streaming* corporativo — retém o histórico do evento para que múltiplos times (ex.: BI/Analytics **e** Agentes) leiam o mesmo fato de forma independente.
2. **Temporal (`http://localhost:8088`):** *Orquestração Durável* — mantém cada pedido vivo por dias (`TimerStarted`), controla *retries* e exibe a linha do tempo de cada pedido.
3. **IA Local (`Ollama qwen3.5:4b`):** *Cérebro Cognitivo* — interpreta o problema logístico e redige a comunicação adequada.
4. **PostgreSQL 16 (`localhost:5435`):** *Estado Semântico + Transactional Outbox* — persiste a ficha com controle de versão (`version` OCC) e garante que nenhuma mensagem se perca.
5. **RabbitMQ (`http://localhost:15675`):** *Smart Routing de Tarefas de Saída* — usa uma `Topic Exchange` para separar entregas urgentes (`canal.whatsapp`), recibos (`canal.email`) e cópia de auditoria (`canal.#`).

## Como Executar

```bash
cd /home/gilson-russo/development/personal/estudo-agentes-always-on
docker compose up -d
uv run python labs/04-enterprise-ecossistema-completo/passo_05_ecossistema_enterprise_completo.py
```

## Painéis Visuais para Inspecionar Depois de Rodar
- **Kafka Web UI (Redpanda Console):** http://127.0.0.1:8089 *(veja **Topics -> `logistica.eventos`** e **Consumer Groups**!)*
- **Temporal Web UI:** http://127.0.0.1:8088 *(veja os fluxos `Running` e `Completed` com o carimbo `rastro_kafka` no input!)*
- **RabbitMQ Management UI:** http://127.0.0.1:15675 *(usuário: `alwayson` / senha: `alwayson_dev` -> veja **Queues** com `fila.whatsapp.urgente`, `fila.email.transacional` e `fila.auditoria.todas` cheias!)*
