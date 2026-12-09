SET search_path TO course, public;
ALTER SEQUENCE event_seq RENAME TO outbox_id_seq;
ALTER SEQUENCE outbox_id_seq OWNED BY outbox.id;
