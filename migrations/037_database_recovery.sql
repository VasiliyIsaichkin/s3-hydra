-- External recovery epochs survive restart. This row cannot detect a lost WAL tail by itself.
CREATE TABLE database_recovery (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 epoch bigint NOT NULL DEFAULT 0 CHECK(epoch>=0),
 recovery_required boolean NOT NULL DEFAULT false,
 reason text CHECK(reason IS NULL OR length(reason)<=64),
 declared_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO database_recovery(singleton) VALUES(true);

-- An inlined view lets the hot path add identity/epoch checks to existing queries.
CREATE VIEW runtime_state AS
 SELECT i.id AS installation_id,s.id AS site_id,r.epoch,r.recovery_required,r.reason,
        (NOT pg_is_in_recovery() AND current_setting('transaction_read_only')='off') AS writer_ready
 FROM installation i CROSS JOIN site s CROSS JOIN database_recovery r
 WHERE NOT s.deleted;
