CREATE TABLE IF NOT EXISTS dim_players (
    player_id INT,
    name VARCHAR(255),
    country VARCHAR(100),
    role VARCHAR(100),
    batting_style VARCHAR(100),
    bowling_style VARCHAR(100),
    effective_from TIMESTAMP,
    effective_to TIMESTAMP,
    is_current BOOLEAN,
    PRIMARY KEY (player_id, effective_from)
);

CREATE TABLE IF NOT EXISTS fact_ball_events (
    event_id BIGSERIAL PRIMARY KEY,
    match_id INT,
    over_no INT,
    ball_in_over INT,
    batsman_id INT,
    bowler_id INT,
    runs INT,
    wicket BOOLEAN,
    event_ts TIMESTAMP
);
