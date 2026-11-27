-- Trigger bodies run as the runtime role. Give it only the helper EXECUTE privileges.
GRANT EXECUTE ON FUNCTION hydra.ui_feed_mark(text,uuid) TO hydra_runtime;
GRANT EXECUTE ON FUNCTION hydra.management_command_terminal(uuid,text) TO hydra_runtime;
