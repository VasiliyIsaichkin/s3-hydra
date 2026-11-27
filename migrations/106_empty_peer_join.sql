CREATE TABLE hydra.peer_join_state (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 installation_id uuid NOT NULL,site_id uuid NOT NULL,donor_site uuid NOT NULL,
 operation_id uuid NOT NULL UNIQUE REFERENCES hydra.recovery_operation,
 completed boolean NOT NULL DEFAULT false,completed_at timestamptz
);
