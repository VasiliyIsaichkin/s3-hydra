CREATE INDEX prepublish_cleanup_due ON mutation_attempt(worker_lease_until,id)
 WHERE request_phase IN ('prepared','create_dispatched','staging','publish_armed','abort_dispatched');
