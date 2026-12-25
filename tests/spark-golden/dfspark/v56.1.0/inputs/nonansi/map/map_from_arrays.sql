--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT map_from_arrays(array(1.0, 3.0), array('2', '4'));

SELECT map_from_arrays(array(2, 5), array('a', 'b'));

SELECT map_from_arrays(array(1, 2), array('a', NULL));

SELECT map_from_arrays(cast(array() as array<int>), cast(array() as array<string>));

SELECT map_from_arrays(NULL, NULL);

SELECT map_from_arrays(array(1), NULL);

SELECT map_from_arrays(NULL, array(1));

SELECT map_from_arrays(array(1, 2, 3), array('a', 'b'));

SELECT map_from_arrays(array(), array('a', 'b'));

SELECT map_from_arrays(array(1, 2, 3), array());

select map_from_arrays(a, b)
from values 
    (array[1], array[1]),
    (array[2, 3, 4], array[2, 3]),
    (array[5], array[4])
as tab(a, b);

select map_from_arrays(a, b)
from values 
    (array[1], array['a']), 
    (NULL, NULL),
    (array[1,2,3], NULL),
    (NULL, array['b', 'c']), 
    (array[4, 5], array['d', 'e']), 
    (array[], array[]),
    (array[6, 7, 8], array['f', 'g', 'h']) 
as tab(a, b);

SELECT map_from_arrays(array(array('a', 'b'), array('c', 'd')), array(struct(1, 2, 3), struct(4, 5, 6)));

SELECT
    map_from_arrays(
        array['outer_key1', 'outer_key2'],
        array[
            -- value for outer_key1: a map itself
            map_from_arrays(
                array['inner_a', 'inner_b'],
                array[1, 2]
            ),
            -- value for outer_key2: another map
            map_from_arrays(
                array['inner_x', 'inner_y', 'inner_z'],
                array[10, 20, 30]
            )
        ]
    ) AS nested_map;

SELECT map_from_arrays(array(true, false, true), array('a', NULL, 'b'));

SELECT map_from_arrays(array(1, 2, 1), array('a', 'b', 'c'));

SELECT map_from_arrays(array('k', 'k', 'k'), array(1, 2, 3));

SELECT map_from_arrays(a, b)
FROM values
    (array[1, 2], array['a', 'b']),
    (array[1, 1], array['x', 'y'])
AS tab(a, b);

SELECT map_from_arrays(CAST(array(2, 5) AS ARRAY<INT>), CAST(array('a', 'b') AS ARRAY<STRING>));

SELECT map_from_arrays(CAST(array('a', 'b', 'c') AS ARRAY<STRING>), CAST(array(1, 2, 3) AS ARRAY<INT>));

SELECT map_from_arrays(array(1, 2, 1), array('a', 'b', 'c'));

SELECT map_from_arrays(array('k', 'k', 'k'), array(1, 2, 3));

SELECT map_from_arrays(array(true, false, true), array('a', NULL, 'b'));

SELECT map_from_arrays(a, b)
FROM values
    (array[1, 2], array['a', 'b']),
    (array[1, 1], array['x', 'y']),
    (array[], array[]),
    (NULL, NULL)
AS tab(a, b);

SELECT map_from_arrays(a, b)
FROM (
    SELECT * FROM values
        (array[99, 98], array['x', 'y'], 1),
        (array[1, 2], array['a', 'b'], 2)
    AS tab(a, b, id)
    ORDER BY id LIMIT 1 OFFSET 1
);
