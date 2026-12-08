# Scalar functions

Function names are case-insensitive. A function given a null argument answers
null unless its row says otherwise. Aggregates (`COUNT`, `SUM`, `MEDIAN`, …) are
listed under [Queries](../language/queries.md#operators), window functions under
[Window functions](../language/windows.md), the JSON functions on
[their own page](json.md), and `CASE`, the operators and the rules a `CAST`
follows under [Expressions and types](expressions.md).

## Strings

`length()`, `substr()`, `upper()`/`lower()`, the functions in this table and
`LIKE`'s `_` count characters, as Postgres and DuckDB do; `strlen()` counts
bytes. A byte that is not UTF-8 counts as one character, so mis-encoded text
never fails a load.

| function | returns |
|---|---|
| `length(s)` | the number of characters |
| `strlen(s)` | the number of bytes |
| `lower(s)`, `upper(s)` | the text in one case; Latin, Greek and Cyrillic map one character to one (`ß` stays) |
| `trim(s[, characters])` | the text without leading and trailing spaces, tabs and line breaks, or, given `characters`, without any of those characters (code points, in any order) at either end: `trim('xxhixx', 'x')` is `hi`, `trim('-.12.3.-', '.-')` is `12.3`, and an empty `characters` strips nothing. `btrim` is another name for it |
| `ltrim(s[, characters])`, `rtrim(s[, characters])` | the same, at the start or at the end only: `ltrim('0001230', '0')` is `1230` |
| `substr(s, start[, length])` | the characters from `start` (from 1) on, or `length` of them; as in Postgres, a `start` before 1 spends `length` from there, so `substr('hello', 0, 2)` is `h` and `substr('hello', -1, 3)` is `h` |
| `left(s, n)`, `right(s, n)` | the first or last `n` characters |
| `lpad(s, length[, fill])`, `rpad(s, length[, fill])` | the text padded on the left or right to `length` with `fill` (a space by default); longer text is cut to `length` |
| `replace(s, from, to)` | every `from` replaced by `to` |
| `translate(s, from, to)` | each character of `from` mapped to the one at the same place in `to`, deleted when `to` is shorter: `translate(cnpj, './-', '')` keeps the digits |
| `concat(a, …)` | the values joined; null when any value is (`a \|\| b` is the same) |
| `concat_ws(sep, a, …)` | the values joined with `sep`, skipping nulls |
| `split_part(s, delimiter, n)` | the `n`-th piece (from 1), or with a negative `n` counting from the end (`-1` is the last); `''` past either end or for `n = 0`; with an empty delimiter the whole text is the one piece, as in Postgres 14 |
| `string_split(s, delimiter)` | the pieces between the delimiters, as a `LIST(STRING)`: the pieces `UNNEST(SPLIT(s, ','))` gives as rows, so `string_split('a,,b', ',')` is `['a', '', 'b']` and `string_split('', ',')` is `['']`, where PostgreSQL's `string_to_array('', ',')` is an empty array. An empty delimiter fails. `str_split` and `string_to_array` are other names for it. A list unnests, counts and indexes as any list does: `CROSS JOIN UNNEST(string_split(lower(tags), ',')) AS t`, `cardinality(string_split(s, ','))`, `string_split(s, ',')[2]` |
| `strpos(s, sub)` | where `sub` first starts (from 1), `0` when it does not occur |
| `starts_with(s, prefix)`, `ends_with(s, suffix)`, `contains(s, sub)` | whether the text starts with, ends with or holds the other |
| `like(s, pattern)` | `s LIKE pattern` as a call |
| `ilike(s, pattern)` | `s ILIKE pattern` as a call: `LIKE` of the text and the pattern each lowered as `lower()` lowers them, so `'ÁRVORE' ILIKE 'á%'` holds and a letter `lower()` keeps (`İ`, `ẞ`) matches only itself |
| `repeat(s, n)` | the text `n` times over |
| `reverse(s)` | the characters in reverse order |
| `initcap(s)` | each run of letters and digits capitalized |
| `unaccent(s)`, `strip_accents(s)` | the accents of Latin letters dropped: `São` → `Sao`, `Æ` → `AE`, `ß` → `ss` |
| `ascii(s)` | the first character's code point |
| `chr(n)` | the character with code point `n` |

## Similar texts

These compare two texts by character, as `length` counts them, and always run
here, never in a source.

| function | returns |
|---|---|
| `levenshtein(a, b)` | the fewest one-character insertions, deletions and substitutions that turn one text into the other, as an `INT`: `levenshtein('TREVESSA', 'TRAVESSA')` is `1`. DuckDB's counts bytes, so an accented letter is two edits there and one here |
| `damerau_levenshtein(a, b)` | the same with a swap of two neighbouring characters as one edit: `damerau_levenshtein('ab', 'ba')` is `1`, where `levenshtein` gives `2`. As in DuckDB, a swapped pair may have edits between its letters, so `'ca'` to `'abc'` is `2` |
| `jaro_similarity(a, b)` | how many characters the texts share, each within half the longer length of its place, and how many of those are in order, as a `FLOAT` from `0` to `1` (DuckDB's score); `0` when either text is empty |
| `jaro_winkler_similarity(a, b)` | the jaro score raised, when above `0.7`, by a tenth of what it lacks of `1` for each of the first four characters the texts share: `jaro_winkler_similarity('SCASFON-RUX', 'SCAFOM-RUX')` is about `0.934`. It favours texts that begin alike, so a letter added in front scores lower than one changed inside (`'BRACADEIRA'` and `'ABRACADEIRA'` about `0.803`, where `levenshtein` gives `1`) |
| `trigram_similarity(a, b)` | the share of three-character runs the texts have in common, as PostgreSQL's pg_trgm `similarity()` counts them, as a `FLOAT` from `0` to `1`: each word of letters and digits lower-cased and padded with two spaces before and one after, the runs of both texts as sets; `0` when either has no word. Word order counts for nothing: `trigram_similarity('NYLON BRACADEIRA', 'bracadeira nylon')` is `1`. pg_trgm answers a `REAL`, the same ratio to about seven digits. A letter is one `initcap` reads as one, Latin, Greek or Cyrillic; pg_trgm also counts the letters of scripts without case and signs such as `ﬁ` |
| `soundex(s)` | the four-character code of how a name sounds, as PostgreSQL's fuzzystrmatch `soundex()` gives it: the first ASCII letter, then the digits of the consonants after it, so `Robert` and `Rupert` are both `R163`; `''` when there is no ASCII letter. A letter outside A–Z is skipped, so `soundex(unaccent(s))` codes accented text. As in PostgreSQL, an `h`, a `w` or any character that is not a letter between two letters of one digit codes both: `Ashcraft` is `A226`, where the census rule gives `A261` |

The distances and the jaro scores take time in the product of the two lengths:
two descriptions of a hundred characters compare in microseconds, while a pair
whose lengths multiply past 100,000,000 (two texts of 10,000 characters) fails
rather than run for seconds; compare a part, as `left(s, 1000)`.
`trigram_similarity` and `soundex` grow with the length alone.

### Finding near-duplicates

Every row against every other is a cross join of `n × n` pairs, 400 million for
20,000 items, so compare only pairs that share something cheap to group by,
such as the first two letters, and score those:

```sql
WITH items AS (
  SELECT code, upper(unaccent(trim(descr))) AS d FROM 'items.csv'
)
SELECT a.code, b.code AS other, a.d, b.d AS other_d,
       jaro_winkler_similarity(a.d, b.d) AS score
FROM items a JOIN items b ON left(a.d, 2) = left(b.d, 2)
WHERE a.code < b.code AND jaro_winkler_similarity(a.d, b.d) > 0.92
ORDER BY score DESC;
```

A pair that differs in the grouping key itself (a letter added in front) is never
compared, so run a second pass grouped by another key, such as the last word,
and keep its pairs by `levenshtein(a.d, b.d) <= 2` or by
`trigram_similarity(a.d, b.d) > 0.6`, which do not lean on the beginning as the
jaro score does.

## Conversions and conditions

The rules of each conversion are under [Expressions and types](expressions.md).

| function | returns |
|---|---|
| `cast(x AS type)` | `x` as `type`; a value that does not convert fails the statement |
| `try_cast(x AS type)` | the same, but null where `x` does not convert |
| `if(cond, a, b)` | `a` when `cond` is true, else `b` |

## Searching rows

`search(cols, text[, unaccent])` is true when a row holds `text` in the given columns:
`*` for every column, `t.*` for one table of a join, `* EXCEPT (a, b)` or
`t.* EXCEPT (…)` to leave some out, `(a, b)` or a single column to name them.
The text is a small query: words must all appear, each in any of the columns;
`-word` keeps the rows without it; `col:word` looks in that column only (a name
that is none of them leaves the whole token as text); `"two words"` is one
phrase. All of it ignores case — accented, Greek and Cyrillic letters too, as
`upper()` and `lower()` fold them, so `crédito` finds `CRÉDITO` (an accent still
counts: `credito` does not, unless the third argument is `true`, which drops
accents on both sides as `unaccent()` does — `credito` then finds `CRÉDITO` and
`strasse` finds `Straße`; it may be a bool `$param`) — and a value is matched as basalt prints it — a
date as `2026-03-01`, a decimal at its scale — so `2026-03` finds March and
`10.50` that amount; a NULL holds nothing. The REPL's `\view` find (`f`) is the
same search over the rows it shows.

```sql
SELECT * FROM 'orders.csv' WHERE search(*, 'north -cancelled');
SELECT o.id, c.name FROM 'orders.csv' o JOIN 'customers.csv' c ON c.id = o.cust
WHERE search(c.*, '"são paulo"');
SELECT COUNT_IF(search((note, memo), 'urgent')) AS urgent FROM 'orders.csv';
SELECT * FROM 'payments.csv' WHERE search(kind, 'credito', true);
```

It is never pushed to a source: a read hands on the columns it searches, every
column for a star and only those listed for `(a, b)`, and it filters here, and a
`WHERE` with `search` stays after the selects and joins it follows. In a join's `ON` it applies to the joined pair — filtering an
inner join, deciding the matches of an outer one. The columns are resolved when
the query is planned, so an unknown name fails `check`; the text may be a
literal or a `$param`. Every searched value is turned into text for each row, so
naming the columns (`search((a, b), …)`) is faster than `*` on a wide table.

## Regular expressions

The pattern syntax is on [Regular expressions](regex.md). A literal pattern is
compiled at plan time, so a malformed one fails `check`; a pattern read from a
column fails the statement at the first row that holds it. Either way the error
names what the pattern holds and where, in characters from 1:

```sql error
SELECT regexp_extract('R$ 12,50', '(?<=R\$ )\d+') AS reais;
-- regular expression `(?<=R\$ )\d+`: lookbehind `(?<=` at position 1 is not supported
```

The engine is its own, and does not support: lookahead and lookbehind (`(?=`,
`(?!`, `(?<=`, `(?<!`); named groups (`(?<name>…)`, `(?P<name>…)`); inline flags
(`(?i)`; `regexp_replace` takes `i` as a flag); atomic groups (`(?>…)`) and
comments (`(?#…)`); backreferences (`\1`, `\k<name>`); the anchors `\A \z \Z \G`
(write `^` and `$`); Unicode classes (`\p{L}`); quoting (`\Q…\E`); POSIX classes
(`[[:alpha:]]`; write `[A-Za-z]`); possessive quantifiers (`a*+`); `\b` inside a
class; any other letter or digit escape; and more than nine capturing groups
(write the others `(?:…)`).

| function | returns |
|---|---|
| `regexp_matches(s, pattern)` | whether the pattern matches anywhere; anchor with `^…$` for the whole string |
| `regexp_extract(s, pattern[, group])` | the match, or the numbered group; null where nothing matches |
| `regexp_extract_all(s, pattern[, group])` | every match, left to right and none overlapping, or the numbered group of each, as a `LIST(STRING)`: `regexp_extract_all('0,30 X 2,75M = 3,13M', '\d+,\d+')` is `['0,30', '2,75', '3,13']`. A group that took no part in a match is null in the list; no match is an empty list. A match of nothing is kept and the search goes on a character past it, so `x*` over `abc` gives four `''`, as in DuckDB. The list unnests, counts and indexes as any list does: `CROSS JOIN UNNEST(regexp_extract_all(descr, '\d+,\d+')) AS t(m)`, `cardinality(regexp_extract_all(s, '\d'))` |
| `regexp_replace(s, pattern, replacement[, flags])` | the text with the first match replaced; `\1`…`\9` in the replacement expand to captured groups and `\0` to the whole match. `flags` is any of `g` (replace every match) and `i` (ignore the case of ASCII letters): `regexp_replace(s, '\s+', ' ', 'g')` |

## Hashes and encodings

The hashes are over the value's text. For a row's change key, write
`md5(concat_ws('|', a, b, c))`: `concat` would make it null whenever a column is.

| function | returns |
|---|---|
| `md5(s)`, `sha256(s)` | the digest as lowercase hex |
| `xxhash64(s)` | the hash as a BIGINT |
| `to_base64(s)` | the Base64 text |
| `from_base64(s)` | the decoded BYTES; `CAST(… AS STRING)` for text |
| `url_encode(s)`, `url_decode(s)` | percent-encoding as RFC 3986 has it; `+` is left alone |

## Numbers

| function | returns |
|---|---|
| `abs(x)` | the absolute value, of `x`'s type |
| `floor(x)`, `ceil(x)` | rounded down or up to a whole number: an INT stays one, a DECIMAL is an exact `DECIMAL(p, 0)`, a FLOAT a FLOAT |
| `round(x[, digits])` | rounded half away from zero, to `digits` decimal places; deliberately engine-side, never pushed down. On a DECIMAL it is exact, and a literal `digits` answers `DECIMAL(p, digits)` (a negative one `DECIMAL(p, 0)`: `round(1234.5, -2)` is `1200`) |
| `trunc(x[, digits])` | as `round`, toward zero: `trunc(-2.7)` is `-2`, `trunc(2.129, 2)` is `2.12` |
| `mod(a, b)` | `a % b`: the remainder, with the dividend's sign — `mod(-7, 3)` is `-1`, `mod(-7.5, 2.25)` is `-0.75`; typed as `%` is, and a zero `b` fails the run |
| `power(base, exponent)` | `base` raised to `exponent`, a FLOAT (PostgreSQL answers a `numeric` for a numeric base) |
| `sqrt(x)` | the square root, a FLOAT (PostgreSQL answers a `numeric` for a numeric `x`) |
| `sign(x)` | `-1`, `0` or `1`, of `x`'s kind (an INT, a `DECIMAL(1,0)` or a FLOAT) |
| `exp(x)`, `ln(x)`, `log10(x)`, `log2(x)`, `log(base, x)` | FLOATs; a logarithm of a number that is not positive, or to a base that is not positive or is 1, is null. There is no one-argument `log`, as engines disagree on its base |
| `cbrt(x)` | the cube root, a FLOAT, defined for negatives |
| `pi()` | π |
| `random()` | a FLOAT from 0 up to, not including, 1, a new one on every row and every call, as PostgreSQL's: never folded into one value for the query nor sent to a SQL source, so `ORDER BY random() LIMIT 10` samples ten rows and `WHERE random() < 0.1` about a tenth; there is no seed |
| `sin(x)`, `cos(x)`, `tan(x)`, `cot(x)` | in radians, FLOATs; `cot(0)` is null |
| `asin(x)`, `acos(x)`, `atan(x)`, `atan2(y, x)` | in radians; `asin`/`acos` outside [-1, 1] are null; `atan2` takes the quadrant from both signs |
| `degrees(x)`, `radians(x)` | converts between the two |
| `gcd(a, b)`, `lcm(a, b)` | INTs, never negative; `gcd(0, 0)` is `0`, `lcm` with a `0` is `0`, and one past the INT range fails the run |
| `factorial(n)` | an INT; a negative `n` is null, past `20!` fails the run |
| `isnan(x)`, `isinf(x)`, `isfinite(x)` | BOOLs, for a FLOAT that came in as `NaN` or `inf` |
| `width_bucket(x, low, high, count)` | the bucket `x` falls in, of `count` equal ones from `low` to `high`, as PostgreSQL numbers them: `1` to `count`, `0` below `low` and `count + 1` at or past `high`, counting down from `low` when it is above `high`. It computes as PostgreSQL resolves the call: exactly when a DECIMAL is among `x`, `low` and `high` and no FLOAT is (`width_bucket(0.3, 0.1, 0.5, 2)` is `2`), else in a float's arithmetic, INTs alone included (`width_bucket(1, 0, 49, 49)` is `1`, where `width_bucket(1, 0.0, 49, 49)` is `2`); a `count` not above 0, equal bounds, a NaN or an infinite bound fail the run, naming `width_bucket` |

Outside its domain a function answers null, as `sqrt(-1)` does; a FLOAT that
overflows is `inf` (`exp(1000)`), as `power` gives. `exp`, `sin`, `cos`, `tan`,
`atan`, `degrees` and `radians` push down to a SQL source, spelled alike in every
dialect; the rest run in basalt.

## Nulls and comparison

| function | returns |
|---|---|
| `coalesce(a, …)` | the first value that is not null (`a ?? b` is the same) |
| `nullif(a, b)` | null when `a = b`, else `a` |
| `greatest(a, b, …)`, `least(a, b, …)` | the largest or smallest value; null arguments are ignored, as in Postgres |

## Dates and times

The units are `year`, `month`, `week`, `day`, `hour`, `minute` and `second`,
in any case and singular or plural (`'hours'` is `'hour'`), as PostgreSQL and
DuckDB read them.
`week` is the ISO week, as PostgreSQL's: it starts on Monday, `extract` numbers
it 1–53 with week 1 holding the year's first Thursday, and `date_diff` counts the
Mondays crossed. `extract` also reads PostgreSQL's `dow`, the weekday from Sunday
as 0 to Saturday as 6; `isodow`, from Monday as 1 to Sunday as 7; `doy`, the day of
the year from 1; `quarter`, 1 to 4; and `isoyear`, the ISO year the week belongs to,
the one holding its Thursday, so `2024-12-30` is in week 1 of 2025 and `2021-01-03`
in week 53 of 2020. These five are `extract`'s alone, in any case but never plural;
`date_trunc`, `date_add` and `date_diff` take the seven units above. `check` rejects
an unknown unit even over a SQL table whose columns it has not seen. `extract`
runs in basalt, never pushed down to a SQL source.

A `DATE` holds about ±5.8 million years, a `TIMESTAMP` ±292,277 years either
side of 1970. A date past what a timestamp holds is an error wherever it would
become one — `CAST(d AS TIMESTAMP)`, a database's text, and the functions below
that read a date as its midnight, so `date_trunc` and `date_diff` on a `DATE`
raise past that range, as `extract`, `epoch` and `strftime` do — as a cast to a
timestamp fails in PostgreSQL and DuckDB — never clamped to the last instant;
`date_add` on a `DATE` stays a date and reaches the whole range.

A `TIME` is a time of day. `extract` takes its `hour`, `minute` or `second`
(and so `hour(t)`, `minute(t)`, `second(t)` and `date_part`); `epoch`,
`epoch_ms` and `epoch_us` count from midnight, as PostgreSQL's
`extract(epoch FROM t)` does; and `date_diff` of two times in hours, minutes or
seconds is that of the same instants of one day: `date_diff('minute', TIME
'10:00', TIME '11:45:30')` is `105`. A unit of a day or longer, a time beside a
date or timestamp in `date_diff`, and `date_trunc`, `date_add` and `strftime`
on a time are errors from `check`.

| function | returns |
|---|---|
| `now()`, `current_timestamp` | the current timestamp, in UTC, one instant for the whole statement |
| `today()`, `current_date` | the current date, that instant's |
| `date_trunc(unit, ts)` | the time cut to the start of its unit; `date_trunc('week', …)` is that Monday at 00:00 |
| `extract(unit FROM ts)` | the unit's number; `extract(unit, ts)` is accepted too |
| `date_add(unit, n, ts)` | the time moved by `n` units; month and year arithmetic clamps the day of the month (`2026-01-31` plus a month is `2026-02-28`) |
| `date_diff(unit, start, end)` | the number of units from `start` to `end` |
| `make_date(year, month, day)` | the date |
| `last_day(d)` | the last day of the month of a date or timestamp, a `DATE`: `last_day(DATE '2024-02-10')` is `2024-02-29` |
| `epoch(ts)` | whole seconds since 1970-01-01 00:00:00, as Unix time counts them (floored, so `1969-12-31 23:59:59.5` is `-1`) |
| `epoch_ms(ts)` | whole milliseconds since 1970-01-01 00:00:00, floored likewise; `to_timestamp(epoch_ms(ts) / 1000.0)` reads it back |
| `epoch_us(ts)` | microseconds since 1970-01-01 00:00:00, a timestamp's full resolution |
| `to_timestamp(seconds)` | the timestamp that many seconds after 1970-01-01 00:00:00 |
| `from_utc_timestamp(ts, zone)` | the wall clock in `zone` at the UTC instant `ts`: `from_utc_timestamp(TIMESTAMP '2026-02-01 01:30:00', 'America/Sao_Paulo')` is `2026-01-31 22:30:00` |
| `to_utc_timestamp(ts, zone)` | the UTC instant at which `zone`'s clock reads `ts`, the other way round |
| `strftime(ts, format)` | the time as text |
| `strptime(text, format)` | the timestamp read out of text: `strptime(dt, '%d/%m/%Y')` |
| `try_strptime(text, format)` | the same, but null where the text does not fit |

A `TIMESTAMP` carries no zone, and basalt reads it as UTC, as `now()` gives it.
A zone's own calendar is `from_utc_timestamp`'s, so the months of São Paulo are
`date_trunc('month', from_utc_timestamp(ts, 'America/Sao_Paulo'))`, and a
`to_utc_timestamp` brings a local start back to UTC to compare with the column.
A zone is an IANA name, `US/Eastern` and the other old spellings included, from
the database basalt carries in its binary (release 2026f), so a query reads the
same on any machine, whatever zoneinfo it has or lacks; `TZDIR`, when set, names
a folder of TZif files read first, for a newer release. Or a zone is a fixed
offset: `-03:00`, `+0530`, `-3`, `UTC`. A name neither gives is an error, from
`check` when it is a literal. Where a zone moves
its clocks, a wall clock they skip reads back at the offset before the change,
so 02:30 on a spring-forward night is 03:30 after it, and one they repeat at its
first occurrence, as PostgreSQL reads them.

SQL's `current_date` and `current_timestamp`, written without parentheses, are
`today()` and `now()`, and `current_time` is `CAST(now() AS TIME)`: every one
of them in a statement reads the same instant, and a SQL source is sent its
value, as it is sent `now()`'s. As in PostgreSQL they are keywords, not columns:
a column of one of those names is read quoted, `"current_date"`, or after its
table, `t.current_date`.

Other dialects' spellings read as these: `year(d)`, `quarter`, `month`, `week`,
`day` (`dayofmonth`), `hour`, `minute` and `second` as `extract`, and so
`dayofweek(d)` as `extract(dow FROM d)` — from Sunday as 0, as DuckDB counts it,
where MySQL's `DAYOFWEEK` counts from 1 — `isodow(d)`, `dayofyear(d)` as `doy` and
`isoyear(d)`; `date_part(unit, d)` as
`extract(unit, d)`, `datediff(unit, start, end)` as `date_diff` (MySQL's
`datediff(end, start)` counts days), and `substring(s, start, n)` or
`SUBSTRING(s FROM start FOR n)` as `substr`; a function of the script by one of
those names is its own. A date or timestamp moves by an `INTERVAL` — `d + INTERVAL
30 DAY`, `d - INTERVAL '1 month'`, `INTERVAL (n) HOUR + ts`, DuckDB's
`date_add(d, INTERVAL 1 WEEK)` and `date_sub` — which reads as `date_add`, a whole
number of one of the units above; an interval anywhere else, and a date plus a bare
number, are errors that say so. A gap compared with an `INTERVAL` — `ts - lag(ts)
OVER (…) > INTERVAL '30' MINUTE`, or `INTERVAL '1' DAY <= b - a` — reads as one side
moved by it (`ts > lag(ts) OVER (…) + INTERVAL '30' MINUTE`), the same rows for
`second`, `minute`, `hour`, `day` and `week`; a month or a year has no one length, so
such a gap in them is refused. `DATE - DATE` is the `INT` number of days between,
as in PostgreSQL and DuckDB (`date_diff('day', b, a)` for `a - b`); any other
difference of dates or timestamps is no value of its own: compare it with an
`INTERVAL` as above, or count it, `date_diff('second', a, b) > 1800`.

```sql
WITH g AS (SELECT u, ts, lag(ts) OVER (PARTITION BY u ORDER BY ts) AS prev FROM 'events.parquet')
SELECT u, ts, CASE WHEN ts - prev > INTERVAL '30' MINUTE THEN 1 ELSE 0 END AS new_session FROM g
```

`strftime` writes these codes, C's in its own locale, and fails on any other, at
`check` where the format is a literal:

| code | writes |
|---|---|
| `%Y` | the year as a date prints it: at least four digits, more past 9999, and `-` before year 0 (`-0001` is 2 BC), so `strftime(d, '%Y-%m-%d')` is `CAST(d AS STRING)` |
| `%y` | the year's last two digits, without the sign |
| `%m`, `%d` | the month and the day of the month, two digits |
| `%e` | the day of the month padded with a space, `' 5'` |
| `%H`, `%M`, `%S` | the hour from `00` to `23`, the minute and the second, two digits |
| `%I`, `%p` | the hour of a 12-hour clock, `12` for midnight and noon, and `AM` or `PM` |
| `%a`, `%A` | the weekday in English, `Mon` or `Monday` |
| `%b`, `%B` | the month in English, `Jan` or `January` |
| `%w`, `%u` | the weekday as a digit, Sunday `0` to Saturday `6`, or Monday `1` to Sunday `7` |
| `%j` | the day of the year, three digits |
| `%V`, `%G` | the ISO week, two digits, and the ISO year it belongs to, written as `%Y` is: `strftime(DATE '2024-12-30', '%G-W%V-%u')` is `2025-W01-1` |
| `%%` | a `%` |

`strptime` reads `%Y %m %d %H %M %S %y %%`; it takes a number
shorter than its width (`3/1/2026`) and pivots `%y` at 69. Text that does not
fit the format, or a day that does not exist, is an error that stops the
statement, as a failed `CAST` does — one bad date in a file loads nothing;
`try_strptime` makes it null instead and the load goes on.

## Bits

The bitwise operators `& | ^ << >> ~` are under
[Expressions and types](expressions.md).

| function | returns |
|---|---|
| `bit_count(n)` | the number of set bits |
| `to_hex(n)` | the integer as lowercase hex |
| `from_hex(s)` | the integer the hex text spells |
