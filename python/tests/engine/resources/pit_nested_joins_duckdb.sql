WITH right_fg0 AS (SELECT *
FROM (SELECT "fg0"."id" AS "id", "fg0"."label" AS "label", "fg0"."id" AS "join_pk_id", "fg0"."k2" AS "join_pk_k2", "fg0"."ts" AS "join_evt_ts", "fg1"."s1" AS "s1", RANK() OVER (PARTITION BY "fg0"."id", "fg0"."ts" ORDER BY "fg1"."ts" DESC) AS pit_rank_hopsworks
FROM "fs1"."labels_1" AS "fg0"
LEFT JOIN "fs1"."sibling_1" AS "fg1" ON "fg0"."id" = "fg1"."id" AND "fg0"."ts" >= "fg1"."ts") AS NA
WHERE "pit_rank_hopsworks" = 1), nested_fg0_1 AS (SELECT *
FROM (SELECT "fg0"."k2" AS "join_pk_k2", "fg2"."k3" AS "k3", "fg0"."ts" AS "join_evt_ts", "fg2"."m1" AS "m1", RANK() OVER (PARTITION BY "fg0"."k2", "fg0"."ts" ORDER BY "fg2"."ts" DESC) AS pit_rank_hopsworks
FROM (SELECT DISTINCT "fg0"."k2", "fg0"."ts"
FROM "fs1"."labels_1" AS "fg0") AS "fg0"
LEFT JOIN "fs1"."middle_1" AS "fg2" ON "fg0"."k2" = "fg2"."k2" AND "fg0"."ts" >= "fg2"."ts") AS NA
WHERE "pit_rank_hopsworks" = 1), nested_fg1_1 AS (SELECT *
FROM (SELECT "nested_fg0_1"."join_evt_ts" AS "join_evt_ts", "nested_fg0_1"."join_pk_k2" AS "join_pk_k2", "nested_fg0_1"."k3" AS "k3", "nested_fg0_1"."m1" AS "m1", "fg3"."l1" AS "x_l1", RANK() OVER (PARTITION BY "nested_fg0_1"."k3", "nested_fg0_1"."join_evt_ts" ORDER BY "fg3"."ts" DESC) AS pit_rank_hopsworks
FROM "nested_fg0_1"
LEFT JOIN "fs1"."leaf_1" AS "fg3" ON "nested_fg0_1"."k3" = "fg3"."k3" AND "nested_fg0_1"."join_evt_ts" >= "fg3"."ts") AS NA
WHERE "pit_rank_hopsworks" = 1) (SELECT "right_fg0"."id" AS "id", "right_fg0"."label" AS "label", "right_fg0"."s1" AS "s1", "nested_fg1_1"."m1" AS "m1", "nested_fg1_1"."x_l1" AS "x_l1"
FROM right_fg0
LEFT JOIN nested_fg1_1 ON "right_fg0"."join_pk_k2" = "nested_fg1_1"."join_pk_k2" AND "right_fg0"."join_evt_ts" = "nested_fg1_1"."join_evt_ts")
