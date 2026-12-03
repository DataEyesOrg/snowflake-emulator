-- Conformance cases for scalar, aggregate, window and table functions that
-- are neither about semi-structured data, nor conversions, nor dates.
--
-- The format is described in semi_structured.sql. The expected rows follow
-- Snowflake's documentation. They have not been recorded from a real account yet.

create or replace table sales (id int, region varchar, amount number(10, 2), tag varchar);

insert into sales values (1, 'east', 10.00, 'a'), (2, 'east', 30.00, 'b'), (3, 'west', 60.00, 'a'), (4, 'west', null, null);

-- Conditionals.
select iff(1 = 1, 'a', 'b'), nvl(null, 2), nvl2(null, 1, 2), zeroifnull(null), nullifzero(0), ifnull(null, 'x'), coalesce(null, 3), decode(2, 1, 'a', 2, 'b', 'z'), decode(9, 1, 'a', 'z'), equal_null(null, null), nullif(1, 1);
--> [["a", 2, 2, 0, null, "x", 3, "b", "z", true, null]]

select greatest(1, 2, null), least(1, 2, null), greatest_ignore_nulls(1, 2, null), least_ignore_nulls(1, 2, null), greatest('a', 'b'), least(2, 1.5);
--> [[null, null, 2, 1, "b", 1.5]]

select boolnot(true), booland(true, false), boolor(1, 0), boolxor(true, false), boolxor(2, 3), booland(1, -1), boolor(null, true);
--> [[false, false, true, true, false, true, true]]

select 'a' like any ('a%', 'b%'), 'a' like all ('a%', '%b'), 'A' ilike 'a', 'abc' ilike any ('ABC', 'x'), 1 in (1, 2), 2 between 1 and 3, 'a' is distinct from null, 1 is not distinct from 1, 'a' not like 'b';
--> [[true, false, true, true, true, true, true, true, true]]

-- Numbers.
select mod(7, 3), mod(-7, 3), sign(-2), abs(-1.5), truncate(1.567, 2), trunc(-1.5), trunc(15, -1), round(2.5), round(-2.5), round(1.2345, 2), round(15, -1), ceil(1.2), floor(-1.2), square(3), round(cbrt(27), 6), power(2, 10), sqrt(16), factorial(5);
--> [[1, -1, -1, 1.5, 1.56, -1, 10, 3, -3, 1.23, 20, 2, -2, 9, 3, 1024, 4, 120]]

select div0(1, 0), div0null(1, 0), div0(10, 4), 10 / 4, 10 / 5, 7 % 3, 2 * 1.5, 0.1 + 0.2, 1e2;
--> [[0, 0, 2.5, 2.5, 2, 1, 3, 0.3, 100]]

select bitand(6, 3), bitor(6, 3), bitxor(6, 3), bitnot(1), bitshiftleft(1, 3), bitshiftright(8, 2);
--> [[2, 7, 5, -2, 8, 2]]

select width_bucket(5, 0, 10, 5), width_bucket(-1, 0, 10, 5), width_bucket(10, 0, 10, 5), width_bucket(5.35, 0.024, 10.06, 5);
--> [[3, 0, 6, 3]]

-- Whole numbers are NUMBER(38, 0): no 32- or 64-bit overflow.
select 2147483647 + 1, 100000 * 100000, 9223372036854775807 + 1, 1 - 2, -(3 * 4), 2 * (3 + 4);
--> [[2147483648, 10000000000, 9223372036854775808, -1, -12, 14]]

select round(haversine(40.7127, -74.0059, 34.0500, -118.2500), 2), round(ln(exp(1)), 6), log(10, 100), round(degrees(pi()), 6), sin(0);
--> [[3936.39, 1, 2, 180, 0]]

-- Text.
select lpad('7', 3, '0'), rpad('7', 3, '0'), initcap('hello world'), reverse('abc'), repeat('ab', 2), translate('abc', 'ab', 'xy'), insert('abcdef', 2, 3, 'ZZ'), left('abc', 2), right('abc', 2), charindex('b', 'abc'), position('b' in 'abc'), contains('abc', 'b'), startswith('abc', 'a'), endswith('abc', 'c');
--> [["007", "700", "Hello World", "cba", "abab", "xyc", "aZZef", "ab", "bc", 2, 2, true, true, true]]

select ltrim('  a'), rtrim('a  '), trim('xxaxx', 'x'), length('abc'), len('abc'), upper('a'), lower('A'), substr('abcdef', 2, 3), substring('abcdef', -3), replace('abc', 'b'), ascii('a'), chr(97), concat_ws('-', 'a', 'b'), editdistance('kitten', 'sitting'), octet_length('aé');
--> [["a", "a", "a", 3, 3, "A", "a", "bcd", "def", "ac", 97, "a", "a-b", 3, 3]]

select split_part('a,b,c', ',', 2), split_part('a,b', ',', -1), split_part('a,b', ',', 0), strtok('a b c', ' ', 2), split('a,b,c', ','), strtok_to_array('a b c'), array_to_string(array_construct('a', 'b'), '-');
--> [["b", "b", "a", "b", ["a", "b", "c"], ["a", "b", "c"], "a-b"]]

select regexp_replace('abc123', '[0-9]+', 'X'), regexp_substr('abc123', '[0-9]+'), regexp_count('a1b2c3', '[0-9]'), regexp_like('abc', 'a.c'), regexp_instr('abc123', '[0-9]'), 'abc' regexp 'a.*', rlike('abc', 'ab.'), regexp_like('abc', 'b');
--> [["abcX", "123", 3, true, 4, true, true, false]]

select regexp_substr('hello world', '(\\w+) (\\w+)', 1, 1, 'e', 2), regexp_replace('abc', '(a)(b)', '\\2\\1'), regexp_substr_all('a1b22', '[0-9]+');
--> [["world", "bac", ["1", "22"]]]

select md5('a'), sha1('a'), sha2('a'), hex_encode('a'), hex_decode_string('61'), base64_encode('a'), base64_decode_string('YQ=='), try_to_binary('zz', 'hex');
--> [["0cc175b9c0f1b6a831c399e269772661", "86f7e437faa5a7fce15d1ddcb9eaeaea377667b8", "ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb", "61", "a", "YQ==", "a", null]]

-- HASH is stable and tells values apart; its values are Snowflake's own.
select hash(1) = hash(1), hash('a', 'b') <> hash('a', 'c'), hash(null) is not null;
--> [[true, true, true]]

select 1 || 'a', 'a' || null, concat('a', 1), case when 1 = 1 then 'a' end, case 2 when 1 then 'a' else 'b' end;
--> [["1a", null, "a1", "a", "b"]]

-- Aggregates.
select count(*), count(amount), sum(amount), round(avg(amount), 2), min(amount), max(amount), count(distinct region), count_if(amount > 10), median(amount), any_value(1) from sales;
--> [[4, 3, 100, 33.33, 10, 60, 2, 2, 30, 1]]

select listagg(tag, ',') within group (order by tag), listagg(distinct tag, '|') within group (order by tag), array_agg(id) within group (order by id desc), array_agg(distinct region) within group (order by region), min_by(id, amount), max_by(id, amount) from sales;
--> [["a,a,b", "a|b", [4, 3, 2, 1], ["east", "west"], 1, 3]]

-- LISTAGG of nothing is an empty string; the other aggregates are NULL.
select listagg(tag), sum(amount), count(amount), max(amount), array_agg(id) from sales where id > 100;
--> [["", null, 0, null, []]]

select booland_agg(amount > 0), boolor_agg(amount > 50), bitand_agg(id), bitor_agg(id), approx_count_distinct(region), hll(region), stddev(id) > 1, var_pop(id) from sales;
--> [[true, true, 0, 7, 2, 2, true, 1.25]]

select percentile_cont(0.5) within group (order by id), percentile_disc(0.5) within group (order by id), median(id), median(amount) from sales;
--> [[2.5, 2, 2.5, 30]]

select region, sum(amount) from sales group by all order by 1;
--> [["east", 40], ["west", 60]]

select region, count(*) from sales group by rollup (region) order by 1 nulls last;
--> [["east", 2], ["west", 2], [null, 4]]

select region, grouping(region), count(*) from sales group by cube (region) order by 1 nulls last;
--> [["east", 0, 2], ["west", 0, 2], [null, 1, 4]]

-- Windows.
select id, row_number() over (partition by region order by id), rank() over (order by region), dense_rank() over (order by region), lag(id) over (order by id), lead(id, 1, 0) over (order by id), first_value(id) over (partition by region order by id), sum(amount) over (partition by region) from sales order by id;
--> [[1, 1, 1, 1, null, 2, 1, 40], [2, 2, 1, 1, 1, 3, 1, 40], [3, 1, 3, 2, 2, 4, 3, 60], [4, 2, 3, 2, 3, 0, 3, 60]]

select id, ratio_to_report(amount) over (), ratio_to_report(amount) over (partition by region), conditional_true_event(amount > 10) over (order by id), sum(amount) over (order by id rows between unbounded preceding and current row) from sales where amount is not null order by id;
--> [[1, 0.1, 0.25, 0, 10], [2, 0.3, 0.75, 1, 40], [3, 0.6, 1, 2, 100]]

select id, ntile(2) over (order by id), nth_value(id, 2) over (order by id rows between unbounded preceding and unbounded following), round(percent_rank() over (order by id), 2), cume_dist() over (order by id) from sales order by id limit 2;
--> [[1, 1, 2, 0, 0.25], [2, 1, 2, 0.33, 0.5]]

select id from sales qualify row_number() over (partition by region order by amount desc nulls last) = 1 order by id;
--> [[2], [3]]

-- A NUMBER column where a function takes a whole number.
select left(tag || 'bcdef', id), right('abcdef', id), substr('abcdef', id, id), lpad('x', id + 1, '-'), rpad('x', id + 1, '-'), repeat('a', id), chr(id + 64), split_part('a,b,c', ',', id), insert('abcdef', id, id, 'Z'), space(id) || '|' from sales where id = 2;
--> [["bb", "ef", "bc", "--x", "x--", "aa", "B", "b", "aZdef", "  |"]]

select bitand(id, 3), bitor(id, 8), bitxor(id, 1), bitnot(id), getbit(id, 1), getbit(11, id), factorial(id), regexp_substr('abcdef', '[a-z]', id, id), regexp_instr('abcabc', 'c', id + 2), charindex('c', 'abcabc', id + 2), array_generate_range(0, id), array_slice([1, 2, 3], id - 1, id) from sales where id = 2;
--> [[2, 10, 3, -3, 1, 0, 2, "c", 6, 6, [0, 1], [2]]]

select bitand_agg(id), bitor_agg(id), bitxor_agg(id) from sales;
--> [[0, 7, 4]]

select id, lag(id, id) over (order by id), lead(id, id - 1, 0) over (order by id), nth_value(id, id) over (order by id rows between unbounded preceding and unbounded following) from sales where id <= 2 order by id;
--> [[1, null, 1, 1], [2, null, 0, 2]]

-- Shapes of a query.
select * from (select region, amount from sales) pivot (sum(amount) for region in ('east', 'west'));
--> [[40, 60]]

select * from (select 1 a, 2 b) unpivot (v for k in (a, b)) order by k;
--> [["A", 1], ["B", 2]]

select top 2 id from sales order by id desc;
--> [[4], [3]]

select id from sales order by id limit 1 offset 2;
--> [[3]]

select * exclude (tag, amount) from sales where id = 1;
--> [[1, "east"]]

select 1 a, a + 1 b, b * 2 c;
--> [[1, 2, 4]]

select id from sales where region = 'east' minus select 1 order by 1;
--> [[2]]

select id from sales intersect select 3;
--> [[3]]

with recursive r (n) as (select 1 union all select n + 1 from r where n < 3) select max(n), count(*) from r;
--> [[3, 3]]

select tag, id from sales order by tag nulls first, id desc limit 2;
--> [[null, 4], ["a", 3]]

select count(*), min(seq4()), max(seq4()) from table(generator(rowcount => 5));
--> [[5, 0, 4]]

select 1 from dual;
--> [[1]]

-- Table functions.
select seq, index, value from table(split_to_table('a,b,,c', ',')) order by index;
--> [[1, 1, "a"], [1, 2, "b"], [1, 3, ""], [1, 4, "c"]]

select s.id, t.index, t.value from sales s, lateral split_to_table(s.region, 'a') t where s.id in (1, 3) order by 1, 2;
--> [[1, 1, "e"], [1, 2, "st"], [3, 1, "west"]]

select index, value from table(strtok_split_to_table('a.b c..d', '. ')) order by index;
--> [[1, "a"], [2, "b"], [3, "c"], [4, "d"]]

-- Structured types hold what their semi-structured kin do.
select [1, 2]::array(number), {'x': 1, 'y': 'a'}::object(x number, y varchar), {'k': 1}::map(varchar, number);
--> [[[1, 2], {"x": 1, "y": "a"}, {"k": 1}]]

select map_keys(m), map_size(m), map_contains_key('k', m), map_contains_key('z', m), map_insert(m, 'b', 2), map_delete(m, 'k'), map_pick(m, 'k'), map_cat(m, {'z': 9}::map(varchar, number)) from (select {'k': 1}::map(varchar, number) m);
--> [[["k"], 1, true, false, {"b": 2, "k": 1}, {}, {"k": 1}, {"k": 1, "z": 9}]]
