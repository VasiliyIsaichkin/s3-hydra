-- Each helper replaces one existing advisory-lock query. Foreground reads gain
-- no round trip. The switch barrier precedes other cross-bank advisory locks.
CREATE FUNCTION hydra.management_guard() RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 PERFORM pg_advisory_xact_lock_shared(3829910790);
 PERFORM pg_advisory_xact_lock(3829910763);
END $$;
CREATE FUNCTION hydra.lock_projection_fact(identity text) RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 PERFORM pg_advisory_xact_lock_shared(3829910790);
 PERFORM pg_advisory_xact_lock(hashtextextended(identity,4412));
END $$;
CREATE FUNCTION hydra.try_projection_peer_lock(identity text) RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 PERFORM pg_advisory_xact_lock_shared(3829910790);
 RETURN pg_try_advisory_xact_lock(hashtextextended(identity,4411));
END $$;
GRANT EXECUTE ON FUNCTION hydra.management_guard(),hydra.lock_projection_fact(text),hydra.try_projection_peer_lock(text) TO hydra_runtime;
