--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT map_from_entries(array[struct(1, 'a'), struct(2, 'b')]);

SELECT map_from_entries(array[struct(1, cast(null as string)), struct(2, 'b')]);

SELECT map_from_entries(data) 
from values 
    (array[struct(1, 'a'), struct(2, 'b')]), 
    (array[struct(3, 'c')]) 
as tab(data);

SELECT map_from_entries(data) 
from values 
    (cast(array[] as array<struct<int, string>>)), 
    (cast(NULL as array<struct<int, string>>)) 
as tab(data);

SELECT map_from_entries(array[struct(NULL, 1)]);

SELECT map_from_entries(NULL);

SELECT map_from_entries(array[NULL]);

SELECT map_from_entries(data)
from values
    (
        array[
            struct(1 as a, 'a' as b), 
            cast(NULL as struct<a int, b string>), 
            cast(NULL as struct<a int, b string>)
        ]
    ),
    (NULL),
    (
        array[
            struct(2 as a, 'b' as b), 
            struct(3 as a, 'c' as b)
        ]
    ),
    (
        array[
            struct(4 as a, 'd' as b),
            cast(NULL as struct<a int, b string>),
            struct(5 as a, 'e' as b),
            struct(6 as a, 'f' as b)
        ]
    )
as tab(data);

SELECT map_from_entries(data) 
from values 
    (NULL), 
    (array[
        struct(1 as a, 'b' as b), 
        struct(2 as a, cast(NULL as string) as b), 
        struct(3 as a, 'd' as b)
    ]), 
    (array[]),
    (NULL) 
as tab(data);

SELECT map_from_entries(array[
    struct(array('a', 'b'), struct(1, 2, 3)), 
    struct(array('c', 'd'), struct(4, 5, 6))
]);

SELECT
    map_from_entries(
        array[
            struct(
                'outer_key1', 
                -- value for outer_key1: a map itself
                map_from_entries(
                    array[
                        struct('inner_a', 1), 
                        struct('inner_b', 2)
                    ]
                )
            ),
            struct(
                'outer_key2',
                -- value for outer_key2: another map
                map_from_entries(
                    array[
                        struct('inner_x', 10), 
                        struct('inner_y', 20), 
                        struct('inner_z', 30)
                    ]
                )
            )
        ]
    ) AS nested_map;

SELECT map_from_entries(array(
    struct(true, 'a'), 
    struct(false, 'b'), 
    struct(true, 'c'),
    struct(false, cast(NULL as string)), 
    struct(true, 'd')
));

SELECT map_from_entries(array(struct(1, 'a'), struct(2, 'b'), struct(1, 'c')));

SELECT map_from_entries(array(struct('k', 1), struct('k', 2), struct('k', 3)));

SELECT map_from_entries(data)
FROM values
    (array[struct(1, 'a'), struct(2, 'b')]),
    (array[struct(1, 'x'), struct(1, 'y')])
AS tab(data);

SELECT map_from_entries(array(
    struct(true, 'a'),
    struct(false, 'b'),
    struct(true, 'c'),
    struct(false, cast(NULL as string)),
    struct(true, 'd')
));

SELECT map_from_entries(array(struct(1, 'a'), struct(2, 'b'), struct(1, 'c')));

SELECT map_from_entries(array(struct('k', 1), struct('k', 2), struct('k', 3)));

SELECT map_from_entries(data)
FROM values
    (array[struct(1, 'a'), struct(2, 'b')]),
    (array[struct(1, 'x'), struct(1, 'y')])
AS tab(data);

SELECT map_from_entries(data)
FROM (
    SELECT * FROM values
        (array[struct(99, 'x'), struct(98, 'y')], 1),
        (array[struct(1, 'a'), struct(2, 'b')], 2)
    AS tab(data, id)
    ORDER BY id LIMIT 1 OFFSET 1
);
