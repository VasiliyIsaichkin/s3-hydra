CREATE TABLE hydra.s3_recovery_apply (
 operation_id uuid PRIMARY KEY REFERENCES hydra.recovery_operation,
 preview_id uuid NOT NULL UNIQUE REFERENCES hydra.s3_recovery_preview,
 preview_revision uuid NOT NULL,confirmed_loss boolean NOT NULL,
 stage text NOT NULL CHECK(stage IN ('modes','revalidate','objects','heads','baseline','finish')),
 cursor uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000'
);
ALTER TABLE hydra.s3_recovery_choice ADD COLUMN applied boolean NOT NULL DEFAULT false;
ALTER TABLE hydra.s3_recovery_candidate ADD COLUMN native_fingerprint bytea CHECK(octet_length(native_fingerprint)=32);
