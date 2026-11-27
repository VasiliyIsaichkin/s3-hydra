-- Portable current-selection dates; user revision timestamps remain immutable.
ALTER TABLE head_resolution ADD COLUMN selection_modified_us bigint NOT NULL DEFAULT 0 CHECK(selection_modified_us>=0 AND selection_modified_us<=253402300799999999);
