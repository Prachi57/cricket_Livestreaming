CREATE TABLE IF NOT EXISTS players (
    player_id INT PRIMARY KEY,
    name VARCHAR(255),
    country VARCHAR(100),
    role VARCHAR(100),
    batting_style VARCHAR(100),
    bowling_style VARCHAR(100),
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);
INSERT INTO players (player_id, name, country, role, batting_style, bowling_style) VALUES
(1,'Virat Kohli','India','Batter','Right-hand bat',''),
(2,'Joe Root','England','Batter','Right-hand bat',''),
(3,'Jasprit Bumrah','India','Bowler','Right-hand bat','Right-arm fast');

CREATE TABLE IF NOT EXISTS matches (
    match_id INT PRIMARY KEY,
    format VARCHAR(20),
    venue VARCHAR(255),
    start_date DATE
);
INSERT INTO matches (match_id, format, venue, start_date) VALUES
(1001,'ODI','Eden Gardens','2020-11-01'),
(1002,'T20','Wankhede','2021-03-05');

CREATE TABLE IF NOT EXISTS ball_by_ball (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    match_id INT,
    over_no INT,
    ball_in_over INT,
    batsman_id INT,
    bowler_id INT,
    runs INT,
    wicket BOOLEAN DEFAULT FALSE,
    event_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
