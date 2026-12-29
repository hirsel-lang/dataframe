-- The answers in floats.txt are DuckDB's: for each statement, the name in the
-- comment above it, then one line for each row with the values separated by `|`.
CREATE TABLE f(id BIGINT, g BIGINT, x DOUBLE, s VARCHAR);
INSERT INTO f VALUES
    (0, 2, 'nan'::DOUBLE, 'ab'),
    (1, 3, NULL, 'a'),
    (2, 0, '5e-324'::DOUBLE, ''),
    (3, 0, NULL, 'a'),
    (4, 0, '5e-324'::DOUBLE, 'a'),
    (5, 1, '0.0'::DOUBLE, 'ab'),
    (6, 0, '1.5'::DOUBLE, 'ab'),
    (7, 3, NULL, NULL),
    (8, 1, '-0.0'::DOUBLE, 'é'),
    (9, 3, NULL, 'a'),
    (10, 0, 'inf'::DOUBLE, 'eight by'),
    (11, 0, '1e+300'::DOUBLE, 'eight by'),
    (12, 3, NULL, NULL),
    (13, 1, '0.0'::DOUBLE, 'a'),
    (14, 1, '-inf'::DOUBLE, 'nine bytf'),
    (15, 3, NULL, 'nine byte'),
    (16, 0, '1e+300'::DOUBLE, 'nine byte'),
    (17, 2, '5e-324'::DOUBLE, 'a'),
    (18, 1, '-0.0'::DOUBLE, NULL),
    (19, 1, NULL, 'é'),
    (20, 0, '5e-324'::DOUBLE, 'nine bytf'),
    (21, 0, '1e+300'::DOUBLE, 'nine bytf'),
    (22, 0, '1e+300'::DOUBLE, 'nine bytf'),
    (23, 1, '-1.5'::DOUBLE, 'nine bytf'),
    (24, 3, NULL, ''),
    (25, 3, NULL, 'é'),
    (26, 3, NULL, 'nine bytf'),
    (27, 2, 'inf'::DOUBLE, NULL),
    (28, 1, 'inf'::DOUBLE, 'ab'),
    (29, 0, '1e+300'::DOUBLE, ''),
    (30, 2, '5e-324'::DOUBLE, 'ab'),
    (31, 3, NULL, 'é'),
    (32, 3, NULL, 'a'),
    (33, 0, '-0.0'::DOUBLE, ''),
    (34, 3, NULL, 'nine byte'),
    (35, 2, 'nan'::DOUBLE, NULL),
    (36, 3, NULL, ''),
    (37, 0, '-0.0'::DOUBLE, NULL),
    (38, 2, NULL, 'a'),
    (39, 2, '1e+300'::DOUBLE, ''),
    (40, 3, NULL, 'nine byte'),
    (41, 3, NULL, NULL),
    (42, 0, '-inf'::DOUBLE, ''),
    (43, 3, NULL, 'ab'),
    (44, 0, '-inf'::DOUBLE, 'nine bytf'),
    (45, 3, NULL, 'a'),
    (46, 3, NULL, 'eight by'),
    (47, 0, '-1.5'::DOUBLE, 'nine byte'),
    (48, 2, 'nan'::DOUBLE, 'nine byte'),
    (49, 0, '-1.5'::DOUBLE, 'é'),
    (50, 0, 'inf'::DOUBLE, ''),
    (51, 2, 'nan'::DOUBLE, ''),
    (52, 1, '1.5'::DOUBLE, 'é'),
    (53, 3, NULL, 'é'),
    (54, 0, 'nan'::DOUBLE, 'é'),
    (55, 3, NULL, 'é'),
    (56, 2, 'nan'::DOUBLE, 'eight by'),
    (57, 3, NULL, ''),
    (58, 2, '1.5'::DOUBLE, 'a'),
    (59, 2, '1.5'::DOUBLE, '');
-- rows
SELECT id, g, x, s FROM f ORDER BY id;
-- groups
SELECT x, count(*), count(x), min(id), max(id) FROM f GROUP BY x ORDER BY min(id);
-- extremes
SELECT g, count(x), min(x), max(x) FROM f GROUP BY g ORDER BY min(id);
-- asc first
SELECT id FROM f ORDER BY x ASC NULLS FIRST, id;
-- pair asc first
SELECT id FROM f ORDER BY g DESC, x ASC NULLS FIRST, id;
-- asc last
SELECT id FROM f ORDER BY x ASC NULLS LAST, id;
-- pair asc last
SELECT id FROM f ORDER BY g DESC, x ASC NULLS LAST, id;
-- desc first
SELECT id FROM f ORDER BY x DESC NULLS FIRST, id;
-- pair desc first
SELECT id FROM f ORDER BY g DESC, x DESC NULLS FIRST, id;
-- desc last
SELECT id FROM f ORDER BY x DESC NULLS LAST, id;
-- pair desc last
SELECT id FROM f ORDER BY g DESC, x DESC NULLS LAST, id;
-- text
SELECT id FROM f ORDER BY s DESC NULLS FIRST, x ASC NULLS LAST, id;
