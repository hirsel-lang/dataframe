-- The answers in joins.txt are DuckDB's: for each statement, the name in the
-- comment above it, then one line for each row with the values separated by `|`.
CREATE TABLE l(id BIGINT, k BIGINT, t VARCHAR);
INSERT INTO l VALUES
    (0, 1, 'a'),
    (1, 2, ''),
    (2, 9223372036854775807, NULL),
    (3, 0, 'b'),
    (4, 1, ''),
    (5, 9223372036854775807, NULL),
    (6, 9223372036854775807, 'a'),
    (7, NULL, 'a'),
    (8, 9223372036854775807, 'a'),
    (9, -1, 'a'),
    (10, 0, 'b'),
    (11, 9223372036854775807, 'b'),
    (12, 1, ''),
    (13, 5, ''),
    (14, 0, 'a'),
    (15, 0, ''),
    (16, 9223372036854775807, 'a'),
    (17, 1, NULL),
    (18, NULL, 'a'),
    (19, 2, 'a'),
    (20, 0, 'b'),
    (21, 1, 'a'),
    (22, 1, 'a'),
    (23, NULL, ''),
    (24, NULL, ''),
    (25, 2, ''),
    (26, 1, ''),
    (27, 2, 'b'),
    (28, 5, NULL),
    (29, 2, 'a'),
    (30, NULL, NULL),
    (31, 1, ''),
    (32, 2, ''),
    (33, 1, 'a'),
    (34, NULL, 'a'),
    (35, 2, 'a'),
    (36, NULL, ''),
    (37, -1, ''),
    (38, NULL, ''),
    (39, 5, 'a');
CREATE TABLE r(id BIGINT, k BIGINT, t VARCHAR);
INSERT INTO r VALUES
    (0, -1, 'b'),
    (1, 6, 'a'),
    (2, 1, ''),
    (3, 9223372036854775807, 'b'),
    (4, -1, NULL),
    (5, NULL, NULL),
    (6, 9223372036854775807, ''),
    (7, 1, ''),
    (8, 0, NULL),
    (9, 1, ''),
    (10, 1, 'b'),
    (11, 0, 'b'),
    (12, 1, 'a'),
    (13, 9223372036854775807, 'a'),
    (14, -1, NULL),
    (15, 1, 'a'),
    (16, 6, 'b'),
    (17, 1, 'b'),
    (18, -1, 'b'),
    (19, -1, 'b'),
    (20, 9223372036854775807, NULL),
    (21, 2, ''),
    (22, 6, NULL),
    (23, -1, ''),
    (24, -1, 'a'),
    (25, 6, NULL),
    (26, 9223372036854775807, NULL),
    (27, 1, 'b'),
    (28, 9223372036854775807, 'b'),
    (29, 2, NULL);
-- left rows
SELECT * FROM l ORDER BY id;
-- right rows
SELECT * FROM r ORDER BY id;
-- all | k | inner
SELECT l.id, r.id FROM l INNER JOIN r ON l.k = r.k ORDER BY l.id, r.id;
-- all | k | left
SELECT l.id, r.id FROM l LEFT JOIN r ON l.k = r.k ORDER BY l.id, r.id;
-- all | k | semi
SELECT l.id FROM l SEMI JOIN r ON l.k = r.k ORDER BY l.id;
-- all | k | anti
SELECT l.id FROM l ANTI JOIN r ON l.k = r.k ORDER BY l.id;
-- all | t | inner
SELECT l.id, r.id FROM l INNER JOIN r ON l.t = r.t ORDER BY l.id, r.id;
-- all | t | left
SELECT l.id, r.id FROM l LEFT JOIN r ON l.t = r.t ORDER BY l.id, r.id;
-- all | t | semi
SELECT l.id FROM l SEMI JOIN r ON l.t = r.t ORDER BY l.id;
-- all | t | anti
SELECT l.id FROM l ANTI JOIN r ON l.t = r.t ORDER BY l.id;
-- all | k t | inner
SELECT l.id, r.id FROM l INNER JOIN r ON l.k = r.k AND l.t = r.t ORDER BY l.id, r.id;
-- all | k t | left
SELECT l.id, r.id FROM l LEFT JOIN r ON l.k = r.k AND l.t = r.t ORDER BY l.id, r.id;
-- all | k t | semi
SELECT l.id FROM l SEMI JOIN r ON l.k = r.k AND l.t = r.t ORDER BY l.id;
-- all | k t | anti
SELECT l.id FROM l ANTI JOIN r ON l.k = r.k AND l.t = r.t ORDER BY l.id;
-- no left | k | inner
SELECT l.id, r.id FROM (SELECT * FROM l WHERE false) l INNER JOIN r ON l.k = r.k ORDER BY l.id, r.id;
-- no left | k | left
SELECT l.id, r.id FROM (SELECT * FROM l WHERE false) l LEFT JOIN r ON l.k = r.k ORDER BY l.id, r.id;
-- no left | k | semi
SELECT l.id FROM (SELECT * FROM l WHERE false) l SEMI JOIN r ON l.k = r.k ORDER BY l.id;
-- no left | k | anti
SELECT l.id FROM (SELECT * FROM l WHERE false) l ANTI JOIN r ON l.k = r.k ORDER BY l.id;
-- no left | t | inner
SELECT l.id, r.id FROM (SELECT * FROM l WHERE false) l INNER JOIN r ON l.t = r.t ORDER BY l.id, r.id;
-- no left | t | left
SELECT l.id, r.id FROM (SELECT * FROM l WHERE false) l LEFT JOIN r ON l.t = r.t ORDER BY l.id, r.id;
-- no left | t | semi
SELECT l.id FROM (SELECT * FROM l WHERE false) l SEMI JOIN r ON l.t = r.t ORDER BY l.id;
-- no left | t | anti
SELECT l.id FROM (SELECT * FROM l WHERE false) l ANTI JOIN r ON l.t = r.t ORDER BY l.id;
-- no left | k t | inner
SELECT l.id, r.id FROM (SELECT * FROM l WHERE false) l INNER JOIN r ON l.k = r.k AND l.t = r.t ORDER BY l.id, r.id;
-- no left | k t | left
SELECT l.id, r.id FROM (SELECT * FROM l WHERE false) l LEFT JOIN r ON l.k = r.k AND l.t = r.t ORDER BY l.id, r.id;
-- no left | k t | semi
SELECT l.id FROM (SELECT * FROM l WHERE false) l SEMI JOIN r ON l.k = r.k AND l.t = r.t ORDER BY l.id;
-- no left | k t | anti
SELECT l.id FROM (SELECT * FROM l WHERE false) l ANTI JOIN r ON l.k = r.k AND l.t = r.t ORDER BY l.id;
-- no right | k | inner
SELECT l.id, r.id FROM l INNER JOIN (SELECT * FROM r WHERE false) r ON l.k = r.k ORDER BY l.id, r.id;
-- no right | k | left
SELECT l.id, r.id FROM l LEFT JOIN (SELECT * FROM r WHERE false) r ON l.k = r.k ORDER BY l.id, r.id;
-- no right | k | semi
SELECT l.id FROM l SEMI JOIN (SELECT * FROM r WHERE false) r ON l.k = r.k ORDER BY l.id;
-- no right | k | anti
SELECT l.id FROM l ANTI JOIN (SELECT * FROM r WHERE false) r ON l.k = r.k ORDER BY l.id;
-- no right | t | inner
SELECT l.id, r.id FROM l INNER JOIN (SELECT * FROM r WHERE false) r ON l.t = r.t ORDER BY l.id, r.id;
-- no right | t | left
SELECT l.id, r.id FROM l LEFT JOIN (SELECT * FROM r WHERE false) r ON l.t = r.t ORDER BY l.id, r.id;
-- no right | t | semi
SELECT l.id FROM l SEMI JOIN (SELECT * FROM r WHERE false) r ON l.t = r.t ORDER BY l.id;
-- no right | t | anti
SELECT l.id FROM l ANTI JOIN (SELECT * FROM r WHERE false) r ON l.t = r.t ORDER BY l.id;
-- no right | k t | inner
SELECT l.id, r.id FROM l INNER JOIN (SELECT * FROM r WHERE false) r ON l.k = r.k AND l.t = r.t ORDER BY l.id, r.id;
-- no right | k t | left
SELECT l.id, r.id FROM l LEFT JOIN (SELECT * FROM r WHERE false) r ON l.k = r.k AND l.t = r.t ORDER BY l.id, r.id;
-- no right | k t | semi
SELECT l.id FROM l SEMI JOIN (SELECT * FROM r WHERE false) r ON l.k = r.k AND l.t = r.t ORDER BY l.id;
-- no right | k t | anti
SELECT l.id FROM l ANTI JOIN (SELECT * FROM r WHERE false) r ON l.k = r.k AND l.t = r.t ORDER BY l.id;
