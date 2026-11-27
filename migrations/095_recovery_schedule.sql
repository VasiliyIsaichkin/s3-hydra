CREATE TABLE hydra.recovery_schedule (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 next_gc_at timestamptz NOT NULL,
 last_auto_snapshot_at timestamptz,
 last_gc_enqueued_at timestamptz
);
