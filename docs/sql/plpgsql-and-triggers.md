# PL/pgSQL and Triggers

Stored functions, `CALL` procedures, `DO` blocks, and triggers work in SQL and PL/pgSQL. External languages like C or Python and event triggers return `0A000`.

## Functions and PL/pgSQL

Standard PL/pgSQL works (`DECLARE` with `%TYPE` and `%ROWTYPE`, loops, conditionals, `SELECT ... INTO`, dynamic `EXECUTE ... USING`, `RETURN QUERY`, `RAISE`). Loops check `statement_timeout` and Go context cancellation so a stuck loop won't hang the process.

`BEGIN ... EXCEPTION` blocks run as subtransactions and roll back earlier writes, local settings, and `NOTIFY` calls in that block if an exception is caught.

<!-- doctest -->
```sql
CREATE TABLE rooms (
    id INT PRIMARY KEY,
    free INT NOT NULL CHECK (free >= 0)
);

CREATE TABLE room_log (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    room_id INT NOT NULL,
    qty INT NOT NULL
);

INSERT INTO rooms VALUES (1, 5);

CREATE FUNCTION take_rooms(rid INT, n INT) RETURNS BOOLEAN
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO room_log (room_id, qty) VALUES (rid, n);
    UPDATE rooms SET free = free - n WHERE id = rid;
    RETURN true;
EXCEPTION WHEN check_violation THEN
    RETURN false;
END;
$$;

SELECT take_rooms(1, 9), take_rooms(1, 2);
SELECT count(*) FROM room_log; -- only the second call stays
```

## Triggers

Row and statement triggers (`BEFORE`, `AFTER`, `INSTEAD OF`) work with `WHEN` filters and `UPDATE OF col`. In a `BEFORE` row trigger, return a modified `NEW` to rewrite the row or `NULL` to skip it.

<!-- doctest -->
```sql
CREATE TABLE pages (
    id INT PRIMARY KEY,
    body TEXT NOT NULL,
    rev INT NOT NULL DEFAULT 1
);

CREATE FUNCTION bump_rev() RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    NEW.rev := OLD.rev + 1;
    RETURN NEW;
END;
$$;

CREATE TRIGGER pages_bump_rev
    BEFORE UPDATE ON pages
    FOR EACH ROW
    EXECUTE FUNCTION bump_rev();

INSERT INTO pages (id, body) VALUES (1, 'hello');
UPDATE pages SET body = 'hello2' WHERE id = 1;
SELECT body, rev FROM pages WHERE id = 1;
```
