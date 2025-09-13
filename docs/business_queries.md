# Business Queries mapping and where they run (batch vs streaming)

## Starters (real-time)
- Current match player's runs, wickets, strike rate, economy -> Streaming
- Player performance over last N matches -> Streaming (incremental) + batch refresh
- Player vs specific opponent in live match -> Streaming join with historical aggregates

## Main Course
- Current batting partnerships and run rates -> Streaming
- Runs per over, wickets lost -> Streaming
- Match summary (inning score, wickets, top batter & bowler) -> Streaming with periodic materialization
- Home vs Away records -> Batch
- Player ranking (last 10 matches) -> Streaming incremental + batch recompute

## Desserts
- Favorite venue -> Batch
- Consistency metric -> Batch
- Batting first vs chasing comparisons -> Batch
