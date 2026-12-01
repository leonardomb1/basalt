# Regular expressions

The regex engine behind `regexp_matches`, `regexp_extract`,
`regexp_extract_all` and `regexp_replace` is a subset, sized for the patterns
SQL actually carries rather than for a dependency. It supports `^ $ . |`,
character classes with ranges and negation, capturing and non-capturing
groups, the escapes `\d \w \s` (and their negations), the word boundaries
`\b` and `\B` (`\b` between a `\w` character and one that is not, the start
and end of the text counting as not), the quantifiers
`* + ?` and counted `{n} {n,} {n,m}` — each greedy, or lazy with a `?`
suffix (`*?`, `{2,4}?`), `\n \t \r`, `\xHH` and `\x{H…}` for a character by
its code point (`\x41` is `A`, `\x{20AC}` is `€`), and an escaped punctuation
character (`\.`, `\$`). Lookaround, backreferences (`\1`), POSIX classes and
every other letter or digit escape (`\A`, `\p{L}`) are **rejected at compile
time** rather than read as literal characters, so an unsupported pattern is an
error and never a silently wrong match. The error names the construct and its
place in characters from 1 — regular expression `(?<=R\$ )\d+`: lookbehind
`(?<=` at position 1 is not supported — and the full list is under
[Scalar functions](functions.md#regular-expressions).

Patterns match characters, not bytes: `.`, a class (`[ç]`, `[à-ú]`, `[^a]`) and
a literal each take one UTF-8 code point, so `regexp_matches('ação', '^a.ão$')`
is true and `regexp_extract('ação', '[ç]')` returns `ç`; a byte that starts no
valid UTF-8 sequence counts as one character. So `\xe9` is `é`, as in RE2 and
PCRE, not the byte `0xE9`: match bytes with the record functions over `BYTES`
(`hex(b) LIKE …`, `u8_at`). `\d \w \s` cover ASCII only, and so does `\b`, as
in DuckDB: `regexp_replace('ação', '\b', '|', 'g')` is `|a|çã|o|`. A boundary
is only ever between two characters, where DuckDB's also finds a `\B` between
the two bytes of `ç`. `i` folds ASCII letters.

Most patterns run on a DFA the engine builds as it reads, so a search takes time
linear in the text whatever the pattern: `(a+)+b` against a long run of `a`s
answers in one pass, and `\b\w+ly\b` reads each word once. The leftmost match
and its groups are the ones a backtracker would find, greedy and lazy
quantifiers included. Two kinds of pattern run on that backtracker instead: a
group repeated past its minimum that can match nothing (`(a*)*`, `(a|)+`), and a
count too large to spell out (`a{1,5000}`); so do the groups of a match some ten
thousand characters long, in a pattern that captures any. There a
pattern that backtracks without end — a nested quantifier against text it fails
on — stops with an error rather than hanging, and a repeated group (`(ab)+`)
repeats up to about 500,000 times in one match, past which the match fails with
the same error — write a group of single characters as a class (`[ax]*`), which
has no limit. A repetition of a group beyond its minimum that matches nothing
ends the loop, as in PostgreSQL, so `regexp_matches('aab', '^(a*)*b$')` is true.
