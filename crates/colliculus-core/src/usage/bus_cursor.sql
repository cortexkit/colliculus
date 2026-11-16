CREATE TABLE usage_bus_cursor (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    through_seq INTEGER NOT NULL CHECK(through_seq >= 0)
);
INSERT INTO usage_bus_cursor VALUES (1, 0);
