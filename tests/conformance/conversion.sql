-- Conformance cases for conversion functions: TRY_CAST, TRY_TO_*, TO_*.
--
-- The format is described in semi_structured.sql. The expected rows follow
-- Snowflake's documentation. They have not been recorded from a real account yet.

create or replace table raw (id int, n varchar, d varchar, b varchar);

insert into raw values (1, '12', '2024-01-15', 'yes'), (2, ' 7.5 ', '2024-02-30', 'off'), (3, 'abc', 'soon', 'maybe'), (4, null, null, null);

select try_cast('12' as int), try_cast('x' as int), try_cast('1.5' as number(10, 2));
--> [[12, null, 1.5]]

select try_cast('2024-02-29' as date), try_cast('2024-02-30' as date), try_cast('nope' as date);
--> [["2024-02-29", null, null]]

select try_cast('true' as boolean), try_cast('maybe' as boolean);
--> [[true, null]]

select try_cast('1.5e2' as float), try_cast('one' as double);
--> [[150.0, null]]

select try_cast('abc' as varchar), try_cast('12:30:00' as time), try_cast('25:00:00' as time);
--> [["abc", "12:30:00", null]]

select try_cast('2024-01-02 03:04:05' as timestamp), try_cast('2024-13-02' as timestamp);
--> [["2024-01-02T03:04:05", null]]

select try_cast('999' as number(2, 0)), try_cast('99' as number(2, 0));
--> [[null, 99]]

select id, try_cast(n as number(10, 1)), try_cast(d as date) from raw order by id;
--> [[1, 12, "2024-01-15"], [2, 7.5, null], [3, null, null], [4, null, null]]

select count(*) from raw where try_cast(n as int) is null;
--> [[2]]

select try_to_number('12'), try_to_number('12.7'), try_to_number('abc'), try_to_number(null);
--> [[12, 13, null, null]]

select try_to_number('12.345', 10, 2), try_to_number('-0.5', 10, 1), try_to_number('1234.5', 4, 1);
--> [[12.35, -0.5, null]]

select try_to_decimal('3.14159', 10, 3), try_to_numeric('42'), try_to_decimal('x', 10, 3);
--> [[3.142, 42, null]]

select try_to_double('1.5'), try_to_double('1e3'), try_to_double('x');
--> [[1.5, 1000.0, null]]

select try_to_boolean('yes'), try_to_boolean('ON'), try_to_boolean('0'), try_to_boolean('f'), try_to_boolean('x');
--> [[true, true, false, false, null]]

select id, try_to_boolean(b) from raw order by id;
--> [[1, true], [2, false], [3, null], [4, null]]

select try_to_date('2024-01-15'), try_to_date('2024-02-30'), try_to_date('bad');
--> [["2024-01-15", null, null]]

select try_to_date('15/01/2024', 'DD/MM/YYYY'), try_to_date('2024-01-15', 'DD/MM/YYYY');
--> [["2024-01-15", null]]

-- Exponents and percent in a numeric format. The elements are Snowflake's;
-- the blanks around the digits are this emulator's reading of its rules.
select trim(to_char(1234, '9D999EE')), trim(to_char(1234, '9.999EEEE')), trim(to_char(0.00012, '9.99eee')), trim(to_char(-1234, '9.9EE')), to_char(0.25, 'TM9%'), trim(to_char(0.25, '99%')), to_char(12, '$TM9'), to_char(-12, 'TM9MI');
--> [["1.234E3", "1.234E+03", "1.2e-4", "-1.2E3", "25%", "25%", "$12", "12-"]]

select to_number('1.234E3', '9.999EE'), to_number('1.234e-2', '9.999EEEE', 10, 5), to_number('25%', '99%', 10, 2), to_number('1e3', 'TME'), try_to_number('1e3', 'TM9'), try_to_number('12', 'TME'), to_number('-12', 'TM'), to_number('$12', '$TM9');
--> [[1234, 0.01234, 0.25, 1000, null, null, -12, 12]]

select try_to_timestamp('2024-01-15 10:20:30'), try_to_timestamp('nope');
--> [["2024-01-15T10:20:30", null]]

select try_to_timestamp('15.01.2024 10:20', 'DD.MM.YYYY HH24:MI'), try_to_timestamp_ntz('2024-01-15T10:20:30');
--> [["2024-01-15T10:20:00", "2024-01-15T10:20:30"]]

select try_to_time('10:20:30'), try_to_time('x');
--> [["10:20:30", null]]

select to_number('12.7'), to_number('12.345', 10, 2), to_decimal('1.25', 10, 1), to_numeric('7');
--> [[13, 12.35, 1.3, 7]]

select to_number(12.5), to_number(-12.5), to_number(true::int);
--> [[13, -13, 1]]

select to_double('1.5'), to_double(2), to_double('1e2');
--> [[1.5, 2.0, 100.0]]

select to_boolean('Yes'), to_boolean('n'), to_boolean(1), to_boolean(0), to_boolean('TRUE');
--> [[true, false, true, false, true]]

select to_varchar(12.50), to_char(123), to_varchar(true), to_varchar('x');
--> [["12.50", "123", "true", "x"]]

select '12'::int + 1, '1.5'::float * 2, '2024-01-15'::date, 'true'::boolean;
--> [[13, 3.0, "2024-01-15", true]]

select coalesce(try_to_number(n), 0) from raw order by id;
--> [[12], [8], [0], [0]]

select sum(try_to_number(n, 10, 1)) from raw;
--> [[19.5]]

select nvl(try_to_date(d), '1970-01-01'::date) from raw order by id;
--> [["2024-01-15"], ["1970-01-01"], ["1970-01-01"], ["1970-01-01"]]

select iff(try_to_number('5') > 3, 'big', 'small'), zeroifnull(try_to_number('x')), nullifzero(0);
--> [["big", 0, null]]

create or replace table nums (n number(10, 3));

insert into nums values (-12.391), (0), (-1), (0.10), (0.01), (3987), (1.111);

create or replace table floats (f float);

insert into floats values (1.2), (123.456), (1234.56), (-123456.789);

select to_char(n, '">"$99.0"<"') from nums order by n;
--> [[">-$12.4<"], ["> -$1.0<"], [">  $0.0<"], [">  $0.0<"], [">  $0.1<"], [">  $1.1<"], ["> $##.#<"]]

select to_char(n, '">"B9,999.0"<"') from nums order by n;
--> [[">   -12.4<"], [">    -1.0<"], [">      .0<"], [">      .0<"], [">      .1<"], [">     1.1<"], ["> 3,987.0<"]]

select to_char(n, '">"TME"<"'), to_char(n, '">"TM9"<"') from nums order by n;
--> [[">-1.2391E1<", ">-12.391<"], [">-1E0<", ">-1.000<"], [">0E0<", ">0.000<"], [">1E-2<", ">0.010<"], [">1E-1<", ">0.100<"], [">1.111E0<", ">1.111<"], [">3.987E3<", ">3987.000<"]]

select to_char(n, '">"0XXX"<"'), to_char(n, '">"S0XXX"<"') from nums order by n;
--> [[">FFF4<", ">-000C<"], [">FFFF<", ">-0001<"], [">0000<", ">+0000<"], [">0000<", ">+0000<"], [">0000<", ">+0000<"], [">0001<", ">+0001<"], [">0F93<", ">+0F93<"]]

select to_varchar(f, '999,999.999'), to_varchar(f, 'S000,000.000') from floats order by f desc;
--> [["   1,234.56 ", "+001,234.560"], ["     123.456", "+000,123.456"], ["       1.2  ", "+000,001.200"], ["-123,456.789", "-123,456.789"]]

select to_varchar(f, 'FM999,999.999') from floats order by f desc;
--> [["1,234.56"], ["123.456"], ["1.2"], ["-123,456.789"]]

select to_char(12, '99'), to_char(-7, '99'), to_char(12, 'S99'), to_char(-7, 'S99'), to_char(12, '99S'), to_char(-7, '99S');
--> [[" 12", " -7", "+12", " -7", "12+", " 7-"]]

select to_char(12, 'MI99'), to_char(-7, 'MI99'), to_char(12, '99MI'), to_char(-7, '99MI'), to_char(12, '$99'), to_char(-7, '$99');
--> [[" 12", "- 7", "12 ", " 7-", " $12", " -$7"]]

select to_char(12, '">"99"<"'), to_varchar(-123.45, '999.99MI'), to_char(1234.5, 'FM9,999.00'), to_char(7, 'FM000');
--> [["> 12<", "123.45-", "1,234.50", "007"]]

select to_number('012,345.67', '999,999.99', 8, 2), to_number('12,345.67', '999,999.99', 8, 2), to_number(' 12,345.67', '999,999.99', 8, 2), to_number('012,345.67', '000,000.00', 8, 2);
--> [[12345.67, 12345.67, 12345.67, 12345.67]]

select try_to_number('12,345.67', '000,000.00', 8, 2), try_to_number(' 12,345.67', '000,000.00', 8, 2), try_to_number('$1,234.50', '$9,999.99', 10, 2), try_to_number('abc', '999');
--> [[null, null, 1234.5, null]]

select to_number(column1, 'MI999|999MI') from values ('-101'), ('102-'), ('103') order by 1;
--> [[-102], [-101], [103]]

select to_decimal('1,234.567', '9,999.999', 10, 1), to_number('FF', 'XX'), to_number('1.5E2', 'TME');
--> [[1234.6, 255, 150]]
