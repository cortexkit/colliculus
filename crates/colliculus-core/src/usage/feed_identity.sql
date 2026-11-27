CREATE TABLE usage_feed_identity (
    singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
    feed_id TEXT NOT NULL
);
INSERT INTO usage_feed_identity VALUES (1, lower(hex(randomblob(16))));
