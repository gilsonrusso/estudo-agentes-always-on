"""
Lab 02 — Padrão de Consumo Serializado por Entidade em PostgreSQL 16+
Demonstra como adquirir um lote de eventos pendentes com Advisory Lock por entity_id,
permitindo múltiplos workers horizontais sem race condition na mesma entidade.
"""

from __future__ import annotations

CLAIM_NEXT_ENTITY_BATCH_SQL = """
WITH candidate_entity AS (
    SELECT e.entity_id
    FROM alwayson_event_inbox e
    WHERE e.status = 'PENDING'
      AND e.available_at <= NOW()
      -- Tenta adquirir lock transacional exclusivo APENAS para esta entity_id;
      -- se outro worker já estiver processando esta entidade, pula sem bloquear!
      AND pg_try_advisory_xact_lock(hashtextextended(e.entity_id, 0))
    ORDER BY e.available_at ASC, e.id ASC
    LIMIT 1
)
SELECT i.*
FROM alwayson_event_inbox i
JOIN candidate_entity c ON c.entity_id = i.entity_id
WHERE i.status = 'PENDING'
  AND i.available_at <= NOW()
ORDER BY i.id ASC
FOR UPDATE SKIP LOCKED;
"""

PROMOTE_DUE_TIMERS_SQL = """
WITH due AS (
    SELECT id, entity_id, expected_generation, reason, payload
    FROM alwayson_timers
    WHERE status = 'SCHEDULED'
      AND fire_at <= NOW()
    ORDER BY fire_at ASC
    LIMIT 100
    FOR UPDATE SKIP LOCKED
),
marked AS (
    UPDATE alwayson_timers t
    SET status = 'FIRED'
    FROM due
    WHERE t.id = due.id
    RETURNING due.*
)
INSERT INTO alwayson_event_inbox (
    idempotency_key,
    entity_id,
    event_type,
    payload,
    expected_generation
)
SELECT
    'timer:fire:' || id::text,
    entity_id,
    'FOLLOWUP_TIMER_FIRED',
    jsonb_build_object('reason', reason, 'data', payload),
    expected_generation
FROM marked
ON CONFLICT (idempotency_key) DO NOTHING;
"""
