-- =========================================================================================
-- SCHEMA DE PRODUÇÃO TIER 1: AGENTES ALWAYS-ON NATIVOS NO POSTGRESQL 16+
-- =========================================================================================
CREATE EXTENSION IF NOT EXISTS vector;

-- 1. GAVETA INBOX (Fila de Entrada com Deduplicação + Reserva "Claim/Lease" para Multi-Worker)
CREATE TABLE IF NOT EXISTS alwayson_event_inbox (
    id BIGSERIAL PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,           -- Escudo 1: Bloqueia webhooks repetidos
    entity_id TEXT NOT NULL,                        -- Identidade do Agente (ex: 'pedido:101')
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    expected_generation BIGINT,                     -- Escudo 4: Carimbo contra Timer Zumbi
    status TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'PROCESSING', 'PROCESSED', 'SKIPPED_STALE', 'DEAD_LETTER')),
    locked_by TEXT,                                 -- Qual Worker reservou este evento agora
    locked_until TIMESTAMPTZ,                       -- Se o Worker morrer no meio do LLM, destrava após expirar
    attempts INT NOT NULL DEFAULT 0,
    available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed_at TIMESTAMPTZ
);

-- Garante evolução suave caso o volume Docker já existisse de versão anterior do lab:
ALTER TABLE alwayson_event_inbox ADD COLUMN IF NOT EXISTS locked_by TEXT;
ALTER TABLE alwayson_event_inbox ADD COLUMN IF NOT EXISTS locked_until TIMESTAMPTZ;
ALTER TABLE alwayson_event_inbox DROP CONSTRAINT IF EXISTS alwayson_event_inbox_status_check;
ALTER TABLE alwayson_event_inbox ADD CONSTRAINT alwayson_event_inbox_status_check
    CHECK (status IN ('PENDING', 'PROCESSING', 'PROCESSED', 'SKIPPED_STALE', 'DEAD_LETTER'));

-- Índice parcial: só indexa o que ainda falta processar (tabela pode ter 50 milhões de históricos e continua 0.1ms!)
CREATE INDEX IF NOT EXISTS idx_inbox_pending_ready
    ON alwayson_event_inbox (available_at, id)
    WHERE status IN ('PENDING', 'PROCESSING');

CREATE INDEX IF NOT EXISTS idx_inbox_entity_active
    ON alwayson_event_inbox (entity_id, status, id)
    WHERE status IN ('PENDING', 'PROCESSING');

-- 2. GAVETA MEMÓRIA (Prontuário do Agente com Cadeado Matemático `version` OCC)
CREATE TABLE IF NOT EXISTS alwayson_entity_state (
    entity_id TEXT PRIMARY KEY,
    current_stage TEXT NOT NULL,
    stage_generation BIGINT NOT NULL DEFAULT 1,
    followups_in_stage INT NOT NULL DEFAULT 0,
    tokens_used_in_stage BIGINT NOT NULL DEFAULT 0,
    state_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    version BIGINT NOT NULL DEFAULT 1,              -- Escudo 3: Sobe +1 a cada gravação (OCC)
    last_proactive_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 3. GAVETA TIMERS (Despertadores Futuros)
CREATE TABLE IF NOT EXISTS alwayson_timers (
    id BIGSERIAL PRIMARY KEY,
    entity_id TEXT NOT NULL,
    expected_generation BIGINT NOT NULL,
    reason TEXT NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    fire_at TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL DEFAULT 'SCHEDULED'
        CHECK (status IN ('SCHEDULED', 'FIRED', 'CANCELLED')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_timers_due
    ON alwayson_timers (fire_at)
    WHERE status = 'SCHEDULED';

-- 4. GAVETA OUTBOX (Saída Transacional Idempotente)
CREATE TABLE IF NOT EXISTS alwayson_outbox (
    id BIGSERIAL PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    entity_id TEXT NOT NULL,
    destination TEXT NOT NULL,
    payload JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'SENT', 'FAILED')),
    attempts INT NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    sent_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_outbox_pending
    ON alwayson_outbox (next_attempt_at, id)
    WHERE status = 'PENDING';
