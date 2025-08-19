CREATE TABLE IF NOT EXISTS user_events (
    id SERIAL PRIMARY KEY,
    user_id TEXT NOT NULL,
    type TEXT NOT NULL,
    data JSONB,
    time TIMESTAMPTZ NOT NULL
);

GRANT ALL PRIVILEGES ON TABLE user_events TO kafka_user;
GRANT USAGE, SELECT ON SEQUENCE user_events_id_seq TO kafka_user;