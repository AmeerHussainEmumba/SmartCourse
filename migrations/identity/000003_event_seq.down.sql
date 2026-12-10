SET search_path TO identity, public;
DROP TABLE IF EXISTS flow_results;
ALTER SEQUENCE event_seq RENAME TO outbox_id_seq;
ALTER SEQUENCE outbox_id_seq OWNED BY outbox.id;
