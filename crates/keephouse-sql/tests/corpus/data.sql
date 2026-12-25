OPTIMIZE TABLE shop.t PARTITION 1 FINAL DEDUPLICATE BY a, b;
OPTIMIZE TABLE t ON CLUSTER c FINAL;
INSERT INTO t (a, `values`, format) VALUES (1, 'a;b', $$c;d$$), (2, 'e''; f', '\\;');
INSERT INTO t VALUES (1), -- one;
 (2) /* two; */;
INSERT INTO TABLE shop.format VALUES (1);
INSERT INTO t FORMAT Values (1, ';'), (2, 'b');
INSERT INTO TABLE FUNCTION file('x;y', 'CSV', 'a Int8') PARTITION BY a VALUES (1);
INSERT INTO FUNCTION null('a Int8') SELECT 1;
INSERT INTO t (a, b) SELECT 1, ';' FROM u SETTINGS async_insert = 0;
INSERT INTO t WITH x AS (SELECT ';' AS v) SELECT v FROM x;
INSERT INTO t (SELECT 1);
INSERT INTO t SELECT 1 FORMAT Null;
INSERT INTO t FROM INFILE 'a;b.csv' COMPRESSION 'gzip' FORMAT CSV;
INSERT INTO t FORMAT JSONEachRow {"a": "x; -- y"}
{"a": "'"}

INSERT INTO shop.t SETTINGS async_insert=1 FORMAT CSV
1,"it's; ok"
2,/* no

INSERT INTO t SELECT a FROM input('a String') FORMAT CSV
"x;y"

DELETE FROM t WHERE a = ';';
DELETE FROM shop.t ON CLUSTER c WHERE 1;
SELECT format FROM t WHERE format FORMAT JSON;
UPDATE shop.t SET a = ';' WHERE b = 1;
WITH 1 AS q INSERT INTO t SELECT q;
DELETE FROM t IN PARTITION 1 WHERE a = 1;
INSERT INTO t FORMAT `Values` (1, ';'), (2, 'b');
INSERT INTO t FORMAT `CSV`
1,x;y

INSERT INTO mail (from, to) FORMAT TSV
ann	hi;y

INSERT INTO FUNCTION file('x', 'TSV', '`from` String') PARTITION BY from FORMAT TSV
a;b

EXPLAIN PLAN header = 1, actions = 1 INSERT INTO t (from) FORMAT TSV
a;b

WITH 1 AS select INSERT INTO t (a) SELECT 1;
WITH 1 AS select INSERT INTO t FORMAT TSV
a;b

-- since 26.12
INSERT INTO mail (from) RETURNING (SELECT count() FROM mail) SETTINGS async_insert = 0 FORMAT TSV
a;b
