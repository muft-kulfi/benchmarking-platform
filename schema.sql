CREATE TABLE bot_metrics (
    time TIMESTAMPTZ NOT NULL,
    submission_id VARCHAR(50) NOT NULL,
    bot_id INT NOT NULL,
    latency_us DOUBLE PRECISION NOT NULL,
    is_successful BOOLEAN NOT NULL
);

-- Convert it into a TimescaleDB hypertable partitioned by time
SELECT create_hypertable('bot_metrics', 'time');

-- Create an index to speed up leaderboard queries filtering by submission
CREATE INDEX ix_submission_time ON bot_metrics (submission_id, time DESC);