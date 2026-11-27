CREATE TABLE hydra.site_retirement_event (
 operation_id uuid PRIMARY KEY,retired_site uuid NOT NULL,replacement_site uuid NOT NULL,
 producer_site uuid NOT NULL,event_clock hydra.action_clock NOT NULL,
 CHECK(retired_site<>replacement_site)
);
CREATE TABLE hydra.site_replacement (
 retired_site uuid PRIMARY KEY REFERENCES hydra.site,replacement_site uuid NOT NULL UNIQUE REFERENCES hydra.site,
 operation_id uuid NOT NULL UNIQUE REFERENCES hydra.recovery_operation,
 donor_site uuid NOT NULL REFERENCES hydra.site,donor_epoch uuid NOT NULL,
 required_through bigint NOT NULL CHECK(required_through>=0),
 checkpoint_grant uuid REFERENCES hydra.snapshot_grant,covered_through bigint NOT NULL DEFAULT 0 CHECK(covered_through>=0),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),verified_at timestamptz
);
