-- Times are microseconds since the Unix epoch, in UTC.

CREATE TABLE IF NOT EXISTS rules (
    id         TEXT PRIMARY KEY,
    user_id    TEXT NOT NULL,
    name       TEXT NOT NULL,
    symbols    TEXT NOT NULL,
    condition  TEXT NOT NULL,
    created_at INTEGER NOT NULL
) STRICT;
CREATE INDEX IF NOT EXISTS rules_by_user ON rules (user_id, created_at);

-- Whether a rule's condition currently holds for a symbol, so it fires again only after it has been false.
CREATE TABLE IF NOT EXISTS rule_states (
    rule_id     TEXT NOT NULL REFERENCES rules (id) ON DELETE CASCADE,
    symbol      TEXT NOT NULL,
    active      INTEGER NOT NULL,
    last_candle TEXT NOT NULL DEFAULT '', -- daily rules: date of the last candle checked
    PRIMARY KEY (rule_id, symbol)
) STRICT, WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS rule_states_by_symbol ON rule_states (symbol);

-- Alerts outlive their rules. dedupe_key is set for events that must alert only once, such as a news item.
CREATE TABLE IF NOT EXISTS alerts (
    seq          INTEGER PRIMARY KEY,
    id           TEXT NOT NULL UNIQUE,
    rule_id      TEXT NOT NULL,
    user_id      TEXT NOT NULL,
    symbol       TEXT NOT NULL,
    triggered_at INTEGER NOT NULL,
    received_at  INTEGER, -- when the live tick arrived; its own time is only precise to the minute
    detected_at  INTEGER NOT NULL,
    vals         TEXT NOT NULL,
    dedupe_key   TEXT UNIQUE
) STRICT;
CREATE INDEX IF NOT EXISTS alerts_by_user ON alerts (user_id, detected_at, seq);

CREATE TABLE IF NOT EXISTS last_ticks (
    symbol TEXT PRIMARY KEY,
    price  REAL NOT NULL,
    time   INTEGER NOT NULL
) STRICT, WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS candles (
    symbol   TEXT NOT NULL,
    interval TEXT NOT NULL,
    start    INTEGER NOT NULL,
    close    REAL NOT NULL,
    PRIMARY KEY (symbol, interval, start)
) STRICT, WITHOUT ROWID;

-- API responses, so that a restart does not spend the credits again.
CREATE TABLE IF NOT EXISTS api_cache (
    key        TEXT PRIMARY KEY,
    body       BLOB NOT NULL,
    expires_at INTEGER NOT NULL
) STRICT;
CREATE INDEX IF NOT EXISTS api_cache_by_expiry ON api_cache (expires_at);
