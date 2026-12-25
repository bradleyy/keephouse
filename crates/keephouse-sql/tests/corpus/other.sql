SELECT 1;
SELECT 'a\';b', '\\'; SELECT 'x''; -- y', "co;l", `b\`;t`, `d``;q`;
SELECT $$a; 'b' -- c
$$, $t_1$ x; $$ ; $t$ $t_1$;
SELECT 1 AS a$b, 2 AS c$$;
SELECT /* a; /* b; */ c; */ 1; /* tail; */
SELECT 1 -- it's; x
; SELECT 2 // don't; y
; SELECT 3 # isn't; z
; #! she'll; w
SELECT arrayMap(x->-x, [1]), 5-(-3), 3 − 1;
SELECT ‘a;'b’ AS x, 1 AS “q;r”;
SELECT '🎉;é' AS `naïve;`;
SELECT x'3B', b'00111011', 0x1F, 1_000, 0b11, .5e-3, 1e+5, t.1.1, (1, (2, 3)).2.1 FROM (SELECT (1, 2) AS t);
SELECT {a:String}, {b:Array(UInt8)}, {c : Map(String, Tuple(x UInt8, y String))};
SELECT a ? 'x;' : 'y;', b::DateTime('UTC'), [1,2][1], map('a;', 1)['a;'] FROM (SELECT 1 a, '2020-01-01' b);
WITH 1 AS insert SELECT insert;
(SELECT 1) UNION ALL (SELECT 2);
FROM t SELECT 1;
SELECT count() FROM t GROUP BY parallel WITH TOTALS;
SELECT count() FROM t GROUP BY parallel WITH ROLLUP;
SELECT count() FROM t GROUP BY parallel WITH CUBE;
SELECT insert INTO OUTFILE '/tmp/x' FORMAT CSV;
SELECT　1﻿;
SELECT 2 INTO OUTFILE '/tmp/x;y' FORMAT CSV SETTINGS format_csv_delimiter = ';';
SET max_threads = 1, param_x = ';';
SET role = 1;
USE shop;
SHOW TABLES;
DESCRIBE TABLE t;
EXISTS TABLE t;
CHECK TABLE t;
EXPLAIN PLAN header = 1, actions = 1 SELECT 1;
EXPLAIN AST CREATE TABLE x (a Int8) ENGINE = Null;
EXPLAIN INSERT INTO t SELECT 1 FORMAT Null;
BEGIN TRANSACTION; COMMIT; ROLLBACK;
SET TRANSACTION SNAPSHOT 1;
SHOW CREATE TABLE t FORMAT TSVRaw;
CREATE TABLE a (x Int8) ENGINE = Null PARALLEL WITH CREATE TABLE b (x Int8) ENGINE = Null;
EXECUTE AS ann SELECT 1;
SELECT 2 -- the end
