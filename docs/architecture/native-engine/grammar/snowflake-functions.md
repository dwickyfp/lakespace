# Snowflake built-in functions in LakeSpace SQL

This file tracks every Snowflake built-in SQL function that is in scope for LakeSpace, with its status in the LakeSpace engine (`engine/crates/lakespace-sql`). Use it to plan and review work on function compatibility.

- Snowflake source: the Snowflake "All functions" reference page, read in December 2026. Out of the list before counting: Information Schema, geospatial, system, Cortex/AI, notification and data metric functions. Grouped entries such as `YEAR*` are split into one row per name: 524 rows.
- LakeSpace baseline: `main` at `ed72f8b` (`src/functions.rs`, `src/plan/functions.rs`), DataFusion 56.

## Statuses

| Status | Count | Meaning |
| --- | --- | --- |
| exists | 123 | Same name and behaviour in LakeSpace. |
| differs | 15 | Same name, different arguments or results. The note says how. |
| spelling | 71 | A Snowflake spelling of a LakeSpace function. Accepted under the spelling decision below. The LakeSpace column is the canonical function it maps to. |
| missing | 167 | Not in LakeSpace yet. The batch column says when it is planned. |
| design | 103 | Needs a design decision before it can be built. |
| refused | 7 | A Snowflake spelling that stays refused because its Snowflake meaning differs from the LakeSpace function its hint points to. |
| out of scope | 38 | Snowflake account, organization or product concepts that LakeSpace does not have. |

LakeSpace column: blank means the same name as the Snowflake function, `—` means none. Batch column: blank when the row needs no more work, `S` = the spelling change, `1`–`6` = function batches. Batches: 1 date and time, 2 string, regex, hash and encoding, 3 conversion, 4 numeric, bitwise, conditional and data generation, 5 aggregate and window, 6 semi-structured, array and vector.

## Spelling decision (2026-12-14)

ADR-002 §4 rule 1 becomes "one canonical name plus Snowflake-compatible spellings". Snowflake spellings such as `YEAR(t)`, `DATEADD`, `NVL` and `TO_CHAR` are accepted and lowered to the canonical function. Spellings from other dialects, such as `DATE_FORMAT`, `STRFTIME`, `MID`, `LCASE`, `NOW` and `TODAY`, stay refused with `LAKESPACE_SYNONYM_NOT_ALLOWED`. Six Snowflake spellings stay refused for now (seven with `LAST_QUERY_ID`), because their Snowflake meaning differs from the function the hint points to: `SHA1`, `STRTOK`, `GET`, `IS_ROLE_IN_SESSION`, `CURRENT_SECONDARY_ROLES` and `UUID_STRING` with arguments. A spelling with different arguments or NULL rules (for example `DECODE`, `MONTHS_BETWEEN`, `DIV0NULL`) gets its own lowering with Snowflake semantics, not a plain rename.

Implementation order: after the current performance work, on the same branch. The spelling change (batch `S`) landed on 14 December 2026, except `DAYOFWEEK` and `DAYOFYEAR`, which need batch 1's units, and `JSON_EXTRACT_PATH_TEXT`. `LAST_QUERY_ID` stays refused: it returns the previous statement's id, not the current one.

## How to update this file

1. When a function lands, change its status to `exists` (or `spelling`) in the same pull request, and set its LakeSpace column to the canonical name.
2. Add the function to `src/functions.rs` and give it a provision in `src/plan/functions.rs`; the `pending_canonical_functions` and NSQL-FN-001 tests fail otherwise.
3. Update the ADR-002 §4 table. The test in `tests/it/frontend.rs` reads its rejected-spellings column.
4. When a design decision is made, move its rows from `design` to `missing` with a batch, or to `out of scope`, and record the decision in ADR-002.
5. Keep the counts in the Statuses table in step with the rows.
6. When Snowflake adds functions, add rows in name order within their category.

## Date and time (39)

| Function | Status | LakeSpace | Batch | Note |
| --- | --- | --- | --- | --- |
| ADD_MONTHS | spelling | DATE_ADD |  | ADD_MONTHS(t, n) lowered to DATE_ADD(MONTH, n, t) |
| CONVERT_TIMEZONE | differs |  |  | only the 2-argument form (zone, t); Snowflake 3-argument form (source zone, target zone, t) is missing |
| DATEADD | spelling | DATE_ADD |  |  |
| DATEDIFF | spelling | DATE_DIFF |  |  |
| DATE_FROM_PARTS | exists |  |  |  |
| DATE_PART | differs |  |  | units are a subset (DAYOFWEEK, DAYOFYEAR, WEEKISO, EPOCH_* missing, batch 1); WEEK ignores the Snowflake WEEK_START session parameter |
| DATE_TRUNC | exists |  |  |  |
| DAY | spelling | DATE_PART |  | DATE_PART(DAY, t) |
| DAYNAME | missing |  | 1 | three-letter English name (Jan, Mon) |
| DAYOFMONTH | spelling | DATE_PART |  | DATE_PART(DAY, t) |
| DAYOFWEEK | spelling | DATE_PART | 1 | DATE_PART(DAYOFWEEK, t), needs batch 1 unit |
| DAYOFWEEKISO | spelling | DATE_PART | 1 | new DATE_PART unit in batch 1; the function form is a Snowflake spelling |
| DAYOFYEAR | spelling | DATE_PART | 1 | DATE_PART(DAYOFYEAR, t), needs batch 1 unit |
| EXTRACT | spelling | DATE_PART |  | EXTRACT(unit FROM t) lowered to DATE_PART |
| HOUR | spelling | DATE_PART |  | DATE_PART(HOUR, t) |
| LAST_DAY | exists |  |  |  |
| LAST_SUCCESSFUL_SCHEDULED_TIME | out of scope | — |  | alert scheduling context; LakeSpace tasks have their own context |
| MINUTE | spelling | DATE_PART |  | DATE_PART(MINUTE, t) |
| MONTH | spelling | DATE_PART |  | DATE_PART(MONTH, t) |
| MONTHNAME | missing |  | 1 | three-letter English name (Jan, Mon) |
| MONTHS_BETWEEN | spelling | DATE_DIFF |  | returns DOUBLE with Snowflake fractional-month rule; not DATE_DIFF |
| NEXT_DAY | missing |  | 1 | day-of-week argument as in Snowflake (first two letters) |
| PREVIOUS_DAY | missing |  | 1 | day-of-week argument as in Snowflake (first two letters) |
| QUARTER | spelling | DATE_PART |  | DATE_PART(QUARTER, t) |
| SCHEDULED_TIME | out of scope | — |  | alert scheduling context; LakeSpace tasks have their own context |
| SECOND | spelling | DATE_PART |  | DATE_PART(SECOND, t) |
| TIMEADD | spelling | DATE_ADD |  |  |
| TIMEDIFF | spelling | DATE_DIFF |  |  |
| TIMESTAMPADD | spelling | DATE_ADD |  |  |
| TIMESTAMPDIFF | spelling | DATE_DIFF |  |  |
| TIMESTAMP_FROM_PARTS | exists |  |  |  |
| TIME_FROM_PARTS | missing |  | 1 | LakeSpace already has TIME (Time64 µs); TO_TIME takes a strftime format like TO_DATE |
| TIME_SLICE | design | — |  | Snowflake puts the unit last: TIME_SLICE(t, n, 'HOUR'); ADR-002 rule 3 puts units first |
| WEEK | spelling | DATE_PART |  | DATE_PART(WEEK, t) |
| WEEKISO | spelling | DATE_PART | 1 | new DATE_PART unit in batch 1; the function form is a Snowflake spelling |
| WEEKOFYEAR | spelling | DATE_PART |  | DATE_PART(WEEK, t) |
| YEAR | spelling | DATE_PART |  | DATE_PART(YEAR, t) |
| YEAROFWEEK | spelling | DATE_PART | 1 | new DATE_PART unit in batch 1; the function form is a Snowflake spelling |
| YEAROFWEEKISO | spelling | DATE_PART | 1 | new DATE_PART unit in batch 1; the function form is a Snowflake spelling |

## String and binary (82)

| Function | Status | LakeSpace | Batch | Note |
| --- | --- | --- | --- | --- |
| ASCII | missing |  | 2 | DataFusion has ascii, chr, octet_length, bit_length, translate; SPACE is repeat(' ', n) |
| BASE64_DECODE_BINARY | missing |  | 2 | DataFusion encode/decode base64; TRY_ forms return NULL |
| BASE64_DECODE_STRING | missing |  | 2 | DataFusion encode/decode base64; TRY_ forms return NULL |
| BASE64_ENCODE | missing |  | 2 | DataFusion encode/decode base64; TRY_ forms return NULL |
| BIT_LENGTH | missing |  | 2 | DataFusion has ascii, chr, octet_length, bit_length, translate; SPACE is repeat(' ', n) |
| CHAR | missing |  | 2 | DataFusion has ascii, chr, octet_length, bit_length, translate; SPACE is repeat(' ', n) |
| CHARINDEX | spelling | POSITION |  | CHARINDEX(sub, s [, start]) |
| CHR | missing |  | 2 | DataFusion has ascii, chr, octet_length, bit_length, translate; SPACE is repeat(' ', n) |
| COLLATE | design | — |  | collation is not in ADR-002; needs a design |
| COLLATION | design | — |  | collation is not in ADR-002; needs a design |
| COMPRESS | design | — |  | which codecs (SNAPPY, ZLIB, ZSTD, BZ2) to support |
| CONCAT | exists |  |  |  |
| CONCAT_WS | spelling | ARRAY_TO_STRING |  | NULL if any argument is NULL, else the values joined by the separator |
| CONTAINS | exists |  |  |  |
| DECOMPRESS_BINARY | design | — |  | which codecs (SNAPPY, ZLIB, ZSTD, BZ2) to support |
| DECOMPRESS_STRING | design | — |  | which codecs (SNAPPY, ZLIB, ZSTD, BZ2) to support |
| EDITDISTANCE | missing |  | 2 | EDITDISTANCE via DataFusion levenshtein; the others as LakeSpace UDFs |
| ENDSWITH | spelling | ENDS_WITH |  |  |
| FORMAT_STRING_TEMPLATE | design | — |  | template syntax and escaping need a design |
| HEX_DECODE_BINARY | missing |  | 2 | DataFusion encode/decode hex; Snowflake HEX_ENCODE is upper case |
| HEX_DECODE_STRING | missing |  | 2 | DataFusion encode/decode hex; Snowflake HEX_ENCODE is upper case |
| HEX_ENCODE | missing |  | 2 | DataFusion encode/decode hex; Snowflake HEX_ENCODE is upper case |
| ILIKE | exists |  |  | syntax |
| ILIKE ANY | exists |  |  | syntax; ANY/ALL forms need a test |
| INITCAP | exists |  |  |  |
| INSERT | missing |  | 2 | overlay semantics; lowered to concat of substrings |
| JAROWINKLER_SIMILARITY | missing |  | 2 | EDITDISTANCE via DataFusion levenshtein; the others as LakeSpace UDFs |
| LEFT | exists |  |  |  |
| LEN | spelling | LENGTH |  |  |
| LENGTH | exists |  |  |  |
| LIKE | exists |  |  | syntax |
| LIKE ALL | exists |  |  | syntax; ANY/ALL forms need a test |
| LIKE ANY | exists |  |  | syntax; ANY/ALL forms need a test |
| LOWER | exists |  |  |  |
| LPAD | exists |  |  |  |
| LTRIM | exists |  |  |  |
| MD5 | exists |  |  |  |
| MD5_BINARY | design | — |  | the _HEX forms are spellings of MD5/SHA2 (rejected under ADR-002 §4 rule 1); _BINARY forms return BINARY and are new |
| MD5_HEX | design | — |  | the _HEX forms are spellings of MD5/SHA2 (rejected under ADR-002 §4 rule 1); _BINARY forms return BINARY and are new |
| MD5_NUMBER | missing |  | 2 | 128-bit and 64-bit integers from the MD5 digest (MD5_NUMBER is obsolete in Snowflake) |
| MD5_NUMBER_LOWER64 | missing |  | 2 | 128-bit and 64-bit integers from the MD5 digest (MD5_NUMBER is obsolete in Snowflake) |
| MD5_NUMBER_UPPER64 | missing |  | 2 | 128-bit and 64-bit integers from the MD5 digest (MD5_NUMBER is obsolete in Snowflake) |
| OCTET_LENGTH | missing |  | 2 | DataFusion has ascii, chr, octet_length, bit_length, translate; SPACE is repeat(' ', n) |
| PARSE_IP | design | — |  | needs an IP address type or a VARIANT result shape |
| PARSE_URL | missing |  | 2 | returns an OBJECT (VARIANT) |
| POSITION | exists |  |  |  |
| REPEAT | exists |  |  |  |
| REPLACE | exists |  |  |  |
| REVERSE | exists |  |  |  |
| RIGHT | exists |  |  |  |
| RPAD | exists |  |  |  |
| RTRIM | exists |  |  |  |
| RTRIMMED_LENGTH | missing |  | 2 | LENGTH(RTRIM(s)) |
| SEARCH | design | — |  | full-text search semantics and its index (search optimization) are not designed |
| SEARCH_IP | design | — |  | full-text search semantics and its index (search optimization) are not designed |
| SHA1 | refused | — |  | Snowflake SHA1 is SHA-1; the current hint points to SHA2(x, 256), a different hash |
| SHA1_BINARY | design | — |  | the _HEX forms are spellings of MD5/SHA2 (rejected under ADR-002 §4 rule 1); _BINARY forms return BINARY and are new |
| SHA1_HEX | design | — |  | the _HEX forms are spellings of MD5/SHA2 (rejected under ADR-002 §4 rule 1); _BINARY forms return BINARY and are new |
| SHA2 | exists |  |  |  |
| SHA2_BINARY | design | — |  | the _HEX forms are spellings of MD5/SHA2 (rejected under ADR-002 §4 rule 1); _BINARY forms return BINARY and are new |
| SHA2_HEX | design | — |  | the _HEX forms are spellings of MD5/SHA2 (rejected under ADR-002 §4 rule 1); _BINARY forms return BINARY and are new |
| SOUNDEX | missing |  | 2 | EDITDISTANCE via DataFusion levenshtein; the others as LakeSpace UDFs |
| SOUNDEX_P123 | missing |  | 2 | EDITDISTANCE via DataFusion levenshtein; the others as LakeSpace UDFs |
| SPACE | missing |  | 2 | DataFusion has ascii, chr, octet_length, bit_length, translate; SPACE is repeat(' ', n) |
| SPLIT | differs |  |  | returns ARRAY(VARCHAR); Snowflake returns an ARRAY of VARIANT |
| SPLIT_PART | exists |  |  |  |
| SPLIT_TO_TABLE | missing |  | 2 | table functions; planned in FROM like FLATTEN |
| STARTSWITH | spelling | STARTS_WITH |  |  |
| STRTOK | refused | — |  | splits on any of a set of delimiter characters; SPLIT_PART splits on a whole string |
| STRTOK_SPLIT_TO_TABLE | missing |  | 2 | table functions; planned in FROM like FLATTEN |
| STRTOK_TO_ARRAY | missing |  | 2 | split on any of the delimiter characters, empty tokens dropped |
| SUBSTR | spelling | SUBSTRING |  |  |
| SUBSTRING | exists |  |  |  |
| TRANSLATE | missing |  | 2 | DataFusion has ascii, chr, octet_length, bit_length, translate; SPACE is repeat(' ', n) |
| TRIM | exists |  |  |  |
| TRY_BASE64_DECODE_BINARY | missing |  | 2 | DataFusion encode/decode base64; TRY_ forms return NULL |
| TRY_BASE64_DECODE_STRING | missing |  | 2 | DataFusion encode/decode base64; TRY_ forms return NULL |
| TRY_HEX_DECODE_BINARY | missing |  | 2 | DataFusion encode/decode hex; Snowflake HEX_ENCODE is upper case |
| TRY_HEX_DECODE_STRING | missing |  | 2 | DataFusion encode/decode hex; Snowflake HEX_ENCODE is upper case |
| UNICODE | missing |  | 2 | DataFusion has ascii, chr, octet_length, bit_length, translate; SPACE is repeat(' ', n) |
| UPPER | exists |  |  |  |
| UUID_STRING | refused | — |  | UUID_STRING() is UUID_RANDOM, but UUID_STRING(uuid, name) builds a v5 UUID; accept the 0-argument form only or keep refused |

## Regular expressions (8)

| Function | Status | LakeSpace | Batch | Note |
| --- | --- | --- | --- | --- |
| REGEXP | spelling | REGEXP_LIKE |  | operator form of REGEXP_LIKE |
| REGEXP_COUNT | exists |  |  |  |
| REGEXP_INSTR | missing |  | 2 | DataFusion regexp_instr |
| REGEXP_LIKE | differs |  |  | matches anywhere in the string; Snowflake matches the whole string |
| REGEXP_REPLACE | exists |  |  |  |
| REGEXP_SUBSTR | exists |  |  |  |
| REGEXP_SUBSTR_ALL | missing |  | 2 | array of every match |
| RLIKE | spelling | REGEXP_LIKE |  |  |

## Conversion (41)

| Function | Status | LakeSpace | Batch | Note |
| --- | --- | --- | --- | --- |
| CAST | exists |  |  |  |
| DATE | design | — |  | a spelling of TO_DATE; also clashes with the DATE literal keyword |
| TIME | spelling | TO_TIME | 1 | after batch 1 |
| TO_ARRAY | missing |  | 3 | VARIANT conversions |
| TO_BINARY | missing |  | 3 | HEX (default), BASE64 or UTF-8 decoding |
| TO_BOOLEAN | missing |  | 3 | Snowflake text values (true/false/yes/no/on/off/t/f/y/n/1/0) |
| TO_CHAR | spelling | TO_VARCHAR |  |  |
| TO_DATE | differs |  |  | strftime formats, not Snowflake format models |
| TO_DECFLOAT | design | — |  | LakeSpace has no DECFLOAT type |
| TO_DECIMAL | spelling | CAST |  | same as TO_NUMBER |
| TO_DOUBLE | missing |  | 3 | CAST/TRY_CAST to DOUBLE, with an optional format |
| TO_IPADDRESS | design | — |  | needs an IP address type or a VARIANT result shape |
| TO_JSON | exists |  |  |  |
| TO_NUMBER | spelling | CAST |  | CAST(x AS DECIMAL(p, s)), default (38, 0) |
| TO_NUMERIC | spelling | CAST |  | same as TO_NUMBER |
| TO_OBJECT | missing |  | 3 | VARIANT conversions |
| TO_TIME | missing |  | 1 | LakeSpace already has TIME (Time64 µs); TO_TIME takes a strftime format like TO_DATE |
| TO_TIMESTAMP | differs |  |  | strftime formats, not Snowflake format models |
| TO_TIMESTAMP_LTZ | spelling | TO_TIMESTAMPTZ |  |  |
| TO_TIMESTAMP_NTZ | spelling | TO_TIMESTAMP |  |  |
| TO_TIMESTAMP_TZ | design | — |  | spellings of TO_TIMESTAMPTZ / TO_TIMESTAMP (the plain forms are already rejected with a hint) |
| TO_UUID | missing |  | 3 | LakeSpace has a UUID type (UUID_RANDOM) |
| TO_VARCHAR | differs |  |  | strftime formats (%Y-%m-%d), not Snowflake format models (YYYY-MM-DD) |
| TO_VARIANT | missing |  | 3 | VARIANT conversions |
| TO_XML | design | — |  | XML values are not in the LakeSpace type system |
| TRY_CAST | exists |  |  |  |
| TRY_TO_BINARY | missing |  | 3 | HEX (default), BASE64 or UTF-8 decoding |
| TRY_TO_BOOLEAN | missing |  | 3 | Snowflake text values (true/false/yes/no/on/off/t/f/y/n/1/0) |
| TRY_TO_DATE | differs |  |  | strftime formats, not Snowflake format models |
| TRY_TO_DECFLOAT | design | — |  | LakeSpace has no DECFLOAT type |
| TRY_TO_DECIMAL | spelling | TRY_CAST |  | same as TRY_TO_NUMBER |
| TRY_TO_DOUBLE | missing |  | 3 | CAST/TRY_CAST to DOUBLE, with an optional format |
| TRY_TO_IPADDRESS | design | — |  | needs an IP address type or a VARIANT result shape |
| TRY_TO_NUMBER | spelling | TRY_CAST |  | TRY_CAST(x AS DECIMAL(p, s)) |
| TRY_TO_NUMERIC | spelling | TRY_CAST |  | TRY_CAST(x AS DECIMAL(p, s)) |
| TRY_TO_TIME | missing |  | 1 | LakeSpace already has TIME (Time64 µs); TO_TIME takes a strftime format like TO_DATE |
| TRY_TO_TIMESTAMP | differs |  |  | strftime formats, not Snowflake format models |
| TRY_TO_TIMESTAMP_LTZ | design | — |  | spellings of TO_TIMESTAMPTZ / TO_TIMESTAMP (the plain forms are already rejected with a hint) |
| TRY_TO_TIMESTAMP_NTZ | design | — |  | spellings of TO_TIMESTAMPTZ / TO_TIMESTAMP (the plain forms are already rejected with a hint) |
| TRY_TO_TIMESTAMP_TZ | design | — |  | spellings of TO_TIMESTAMPTZ / TO_TIMESTAMP (the plain forms are already rejected with a hint) |
| TRY_TO_UUID | missing |  | 3 | LakeSpace has a UUID type (UUID_RANDOM) |

## Conditional (26)

| Function | Status | LakeSpace | Batch | Note |
| --- | --- | --- | --- | --- |
| BETWEEN | exists |  |  | syntax |
| BOOLAND | missing |  | 4 | boolean logic on numbers (non-zero is TRUE) |
| BOOLNOT | missing |  | 4 | boolean logic on numbers (non-zero is TRUE) |
| BOOLOR | missing |  | 4 | boolean logic on numbers (non-zero is TRUE) |
| BOOLXOR | missing |  | 4 | boolean logic on numbers (non-zero is TRUE) |
| CASE | exists |  |  | syntax |
| COALESCE | exists |  |  |  |
| DECODE | spelling | CASE ... END |  | lowered to CASE; NULL matches NULL (unlike CASE) |
| GREATEST | exists |  |  |  |
| GREATEST_IGNORE_NULLS | missing |  | 4 | DataFusion greatest/least already skip NULLs; LakeSpace GREATEST/LEAST return NULL, so these lower to the DataFusion form |
| IFF | exists |  |  |  |
| IFNULL | spelling | COALESCE |  |  |
| IN | exists |  |  | syntax |
| IS DISTINCT FROM | exists |  |  | syntax |
| IS NULL | exists |  |  | syntax |
| IS_NULL_VALUE | spelling | IS_VARIANT_NULL |  |  |
| LEAST | exists |  |  |  |
| LEAST_IGNORE_NULLS | missing |  | 4 | DataFusion greatest/least already skip NULLs; LakeSpace GREATEST/LEAST return NULL, so these lower to the DataFusion form |
| NULLIF | exists |  |  |  |
| NULLIFZERO | spelling | NULLIF |  | NULLIF(x, 0) |
| NVL | spelling | COALESCE |  |  |
| NVL2 | spelling | IFF |  |  |
| REGR_VALX | missing |  | 4 | CASE: NULL when either argument is NULL |
| REGR_VALY | missing |  | 4 | CASE: NULL when either argument is NULL |
| ZEROIFNULL | spelling | COALESCE |  | COALESCE(x, 0) |
| [ NOT ] EQUAL_NULL | exists |  |  | syntax |

## Numeric (37)

| Function | Status | LakeSpace | Batch | Note |
| --- | --- | --- | --- | --- |
| ABS | exists |  |  |  |
| ACOS | missing |  | 4 | DataFusion math functions; SQUARE is x * x |
| ACOSH | missing |  | 4 | DataFusion math functions; SQUARE is x * x |
| ASIN | missing |  | 4 | DataFusion math functions; SQUARE is x * x |
| ASINH | missing |  | 4 | DataFusion math functions; SQUARE is x * x |
| ATAN | missing |  | 4 | DataFusion math functions; SQUARE is x * x |
| ATAN2 | missing |  | 4 | DataFusion math functions; SQUARE is x * x |
| ATANH | missing |  | 4 | DataFusion math functions; SQUARE is x * x |
| CBRT | missing |  | 4 | DataFusion math functions; SQUARE is x * x |
| CEIL | exists |  |  |  |
| COS | missing |  | 4 | DataFusion math functions; SQUARE is x * x |
| COSH | missing |  | 4 | DataFusion math functions; SQUARE is x * x |
| COT | missing |  | 4 | DataFusion math functions; SQUARE is x * x |
| DEGREES | missing |  | 4 | DataFusion math functions; SQUARE is x * x |
| DIV0 | spelling | IFF |  | IFF(d = 0, 0, n / d) |
| DIV0NULL | spelling | IFF |  | 0 when d is 0 or NULL, else n / d |
| EXP | exists |  |  |  |
| FACTORIAL | missing |  | 4 | DataFusion math functions; SQUARE is x * x |
| FLOOR | exists |  |  |  |
| LN | exists |  |  |  |
| LOG | exists |  |  |  |
| MOD | exists |  |  |  |
| PI | missing |  | 4 | DataFusion math functions; SQUARE is x * x |
| POW | spelling | POWER |  |  |
| POWER | exists |  |  |  |
| RADIANS | missing |  | 4 | DataFusion math functions; SQUARE is x * x |
| ROUND | exists |  |  |  |
| SIGN | exists |  |  |  |
| SIN | missing |  | 4 | DataFusion math functions; SQUARE is x * x |
| SINH | missing |  | 4 | DataFusion math functions; SQUARE is x * x |
| SQRT | exists |  |  |  |
| SQUARE | missing |  | 4 | DataFusion math functions; SQUARE is x * x |
| TAN | missing |  | 4 | DataFusion math functions; SQUARE is x * x |
| TANH | missing |  | 4 | DataFusion math functions; SQUARE is x * x |
| TRUNC | differs |  |  | numbers only; TRUNC(date, unit) is rejected with a hint to DATE_TRUNC |
| TRUNCATE | spelling | TRUNC |  |  |
| WIDTH_BUCKET | missing |  | 4 |  |

## Bitwise (7)

| Function | Status | LakeSpace | Batch | Note |
| --- | --- | --- | --- | --- |
| BITAND | missing |  | 4 | DataFusion bitwise operators (& / # ~ << >>) |
| BITNOT | missing |  | 4 | DataFusion bitwise operators (& / # ~ << >>) |
| BITOR | missing |  | 4 | DataFusion bitwise operators (& / # ~ << >>) |
| BITSHIFTLEFT | missing |  | 4 | DataFusion bitwise operators (& / # ~ << >>) |
| BITSHIFTRIGHT | missing |  | 4 | DataFusion bitwise operators (& / # ~ << >>) |
| BITXOR | missing |  | 4 | DataFusion bitwise operators (& / # ~ << >>) |
| GETBIT | missing |  | 4 | DataFusion bitwise operators (& / # ~ << >>) |

## Hash (1)

| Function | Status | LakeSpace | Batch | Note |
| --- | --- | --- | --- | --- |
| HASH | design | — |  | Snowflake's 64-bit hash values are not documented; a LakeSpace hash would give different numbers |

## Aggregate (85)

| Function | Status | LakeSpace | Batch | Note |
| --- | --- | --- | --- | --- |
| ACCUMULATE | design | — |  | lambdas and semantic-view metrics: LakeSpace SQL has no lambda syntax (validator rejects it) |
| AGG | design | — |  | lambdas and semantic-view metrics: LakeSpace SQL has no lambda syntax (validator rejects it) |
| ANY_VALUE | exists |  |  |  |
| APPROXIMATE_JACCARD_INDEX | design | — |  | sketch state functions: the stored state format must be stable across releases and is a design decision |
| APPROXIMATE_SIMILARITY | design | — |  | sketch state functions: the stored state format must be stable across releases and is a design decision |
| APPROX_COUNT_DISTINCT | exists |  |  |  |
| APPROX_PERCENTILE | exists |  |  |  |
| APPROX_PERCENTILE_ACCUMULATE | design | — |  | sketch state functions: the stored state format must be stable across releases and is a design decision |
| APPROX_PERCENTILE_COMBINE | design | — |  | sketch state functions: the stored state format must be stable across releases and is a design decision |
| APPROX_PERCENTILE_ESTIMATE | design | — |  | sketch state functions: the stored state format must be stable across releases and is a design decision |
| APPROX_TOP_K | missing |  | 5 |  |
| APPROX_TOP_K_ACCUMULATE | design | — |  | sketch state functions: the stored state format must be stable across releases and is a design decision |
| APPROX_TOP_K_COMBINE | design | — |  | sketch state functions: the stored state format must be stable across releases and is a design decision |
| APPROX_TOP_K_ESTIMATE | design | — |  | sketch state functions: the stored state format must be stable across releases and is a design decision |
| ARRAY_AGG | exists |  |  |  |
| ARRAY_SUM | missing |  | 6 | DataFusion array functions; positions are 0-based in Snowflake, 1-based in DataFusion |
| ARRAY_UNION_AGG | missing |  | 5 | array_agg(DISTINCT) over flattened arrays |
| ARRAY_UNIQUE_AGG | missing |  | 5 | array_agg(DISTINCT) over flattened arrays |
| AVG | exists |  |  |  |
| BITAND_AGG | missing |  | 5 | DataFusion bit_and/bit_or/bit_xor |
| BITMAP_ABSOLUTE_POSITION | design | — |  | bitmap count-distinct needs a stored bitmap format |
| BITMAP_AND | design | — |  | bitmap count-distinct needs a stored bitmap format |
| BITMAP_AND_AGG | design | — |  | bitmap count-distinct needs a stored bitmap format |
| BITMAP_BIT_POSITION | design | — |  | bitmap count-distinct needs a stored bitmap format |
| BITMAP_BUCKET_NUMBER | design | — |  | bitmap count-distinct needs a stored bitmap format |
| BITMAP_CONSTRUCT_AGG | design | — |  | bitmap count-distinct needs a stored bitmap format |
| BITMAP_COUNT | design | — |  | bitmap count-distinct needs a stored bitmap format |
| BITMAP_OR | design | — |  | bitmap count-distinct needs a stored bitmap format |
| BITMAP_OR_AGG | design | — |  | bitmap count-distinct needs a stored bitmap format |
| BITMAP_TO_ARRAY | design | — |  | bitmap count-distinct needs a stored bitmap format |
| BITOR_AGG | missing |  | 5 | DataFusion bit_and/bit_or/bit_xor |
| BITXOR_AGG | missing |  | 5 | DataFusion bit_and/bit_or/bit_xor |
| BOOLAND_AGG | spelling | BOOL_AND |  |  |
| BOOLOR_AGG | spelling | BOOL_OR |  |  |
| BOOLXOR_AGG | missing |  | 5 | DataFusion bit_and/bit_or/bit_xor |
| CORR | missing |  | 5 | DataFusion has corr, covar_* and regr_* |
| COUNT | exists |  |  |  |
| COUNT_IF | exists |  |  |  |
| COVAR_POP | missing |  | 5 | DataFusion has corr, covar_* and regr_* |
| COVAR_SAMP | missing |  | 5 | DataFusion has corr, covar_* and regr_* |
| DATASKETCHES_HLL | design | — |  | sketch state functions: the stored state format must be stable across releases and is a design decision |
| DATASKETCHES_HLL_ACCUMULATE | design | — |  | sketch state functions: the stored state format must be stable across releases and is a design decision |
| DATASKETCHES_HLL_COMBINE | design | — |  | sketch state functions: the stored state format must be stable across releases and is a design decision |
| DATASKETCHES_HLL_ESTIMATE | design | — |  | sketch state functions: the stored state format must be stable across releases and is a design decision |
| GROUPING | exists |  |  |  |
| GROUPING_ID | missing |  | 5 | same as GROUPING with several arguments in Snowflake |
| HASH_AGG | design | — |  | Snowflake's 64-bit hash values are not documented; a LakeSpace hash would give different numbers |
| HLL | spelling | APPROX_COUNT_DISTINCT |  |  |
| HLL_ACCUMULATE | design | — |  | sketch state functions: the stored state format must be stable across releases and is a design decision |
| HLL_COMBINE | design | — |  | sketch state functions: the stored state format must be stable across releases and is a design decision |
| HLL_ESTIMATE | design | — |  | sketch state functions: the stored state format must be stable across releases and is a design decision |
| HLL_EXPORT | design | — |  | sketch state functions: the stored state format must be stable across releases and is a design decision |
| HLL_IMPORT | design | — |  | sketch state functions: the stored state format must be stable across releases and is a design decision |
| KURTOSIS | missing |  | 5 |  |
| LISTAGG | exists |  |  |  |
| MAX | exists |  |  |  |
| MAX_BY | exists |  |  |  |
| MEDIAN | exists |  |  |  |
| MIN | exists |  |  |  |
| MINHASH | design | — |  | sketch state functions: the stored state format must be stable across releases and is a design decision |
| MINHASH_COMBINE | design | — |  | sketch state functions: the stored state format must be stable across releases and is a design decision |
| MIN_BY | exists |  |  |  |
| MODE | missing |  | 5 | most frequent value; ties need a rule (Snowflake picks any) |
| OBJECT_AGG | exists |  |  |  |
| PERCENTILE_CONT | exists |  |  |  |
| PERCENTILE_DISC | exists |  |  |  |
| REGR_AVGX | missing |  | 5 | DataFusion has corr, covar_* and regr_* |
| REGR_AVGY | missing |  | 5 | DataFusion has corr, covar_* and regr_* |
| REGR_COUNT | missing |  | 5 | DataFusion has corr, covar_* and regr_* |
| REGR_INTERCEPT | missing |  | 5 | DataFusion has corr, covar_* and regr_* |
| REGR_R2 | missing |  | 5 | DataFusion has corr, covar_* and regr_* |
| REGR_SLOPE | missing |  | 5 | DataFusion has corr, covar_* and regr_* |
| REGR_SXX | missing |  | 5 | DataFusion has corr, covar_* and regr_* |
| REGR_SXY | missing |  | 5 | DataFusion has corr, covar_* and regr_* |
| REGR_SYY | missing |  | 5 | DataFusion has corr, covar_* and regr_* |
| SKEW | missing |  | 5 |  |
| STDDEV | spelling | STDDEV_SAMP |  |  |
| STDDEV_POP | exists |  |  |  |
| STDDEV_SAMP | exists |  |  |  |
| SUM | exists |  |  |  |
| VARIANCE | spelling | VAR_SAMP |  |  |
| VARIANCE_POP | design | — |  | spellings of VAR_SAMP / VAR_POP (VARIANCE is already rejected with a hint) |
| VARIANCE_SAMP | design | — |  | spellings of VAR_SAMP / VAR_POP (VARIANCE is already rejected with a hint) |
| VAR_POP | exists |  |  |  |
| VAR_SAMP | exists |  |  |  |

## Window (17)

| Function | Status | LakeSpace | Batch | Note |
| --- | --- | --- | --- | --- |
| CONDITIONAL_CHANGE_EVENT | missing |  | 5 | running count over LAG / a boolean |
| CONDITIONAL_TRUE_EVENT | missing |  | 5 | running count over LAG / a boolean |
| CUME_DIST | exists |  |  |  |
| DENSE_RANK | exists |  |  |  |
| FIRST_VALUE | exists |  |  |  |
| INTERPOLATE_BFILL | missing |  | 5 | window functions; need DataFusion user-defined window functions |
| INTERPOLATE_FFILL | missing |  | 5 | window functions; need DataFusion user-defined window functions |
| INTERPOLATE_LINEAR | missing |  | 5 | window functions; need DataFusion user-defined window functions |
| LAG | exists |  |  |  |
| LAST_VALUE | exists |  |  |  |
| LEAD | exists |  |  |  |
| NTH_VALUE | exists |  |  |  |
| NTILE | exists |  |  |  |
| PERCENT_RANK | exists |  |  |  |
| RANK | exists |  |  |  |
| RATIO_TO_REPORT | missing |  | 5 | x / SUM(x) OVER (PARTITION BY ...) |
| ROW_NUMBER | exists |  |  |  |

## Semi-structured and array (92)

| Function | Status | LakeSpace | Batch | Note |
| --- | --- | --- | --- | --- |
| ARRAYS_OVERLAP | missing |  | 6 | DataFusion array functions; positions are 0-based in Snowflake, 1-based in DataFusion |
| ARRAYS_TO_OBJECT | missing |  | 6 |  |
| ARRAYS_ZIP | missing |  | 6 | DataFusion array functions; positions are 0-based in Snowflake, 1-based in DataFusion |
| ARRAY_APPEND | exists |  |  |  |
| ARRAY_CAT | spelling | ARRAY_CONCAT |  |  |
| ARRAY_COMPACT | missing |  | 6 | DataFusion array functions; positions are 0-based in Snowflake, 1-based in DataFusion |
| ARRAY_CONSTRUCT | differs |  |  | returns a typed ARRAY(T); Snowflake returns an ARRAY of VARIANT |
| ARRAY_CONSTRUCT_COMPACT | missing |  | 6 |  |
| ARRAY_CONSTRUCT_STRUCTURED | design | — |  | structured ARRAY/OBJECT types vs VARIANT; LakeSpace has ARRAY(T) and STRUCT |
| ARRAY_CONTAINS | differs |  |  | argument order is reversed: LakeSpace ARRAY_CONTAINS(array, value), Snowflake ARRAY_CONTAINS(value, array) |
| ARRAY_DISTINCT | exists |  |  |  |
| ARRAY_EXCEPT | missing |  | 6 | DataFusion array functions; positions are 0-based in Snowflake, 1-based in DataFusion |
| ARRAY_FLATTEN | missing |  | 6 | DataFusion array functions; positions are 0-based in Snowflake, 1-based in DataFusion |
| ARRAY_GENERATE_RANGE | missing |  | 6 |  |
| ARRAY_INSERT | missing |  | 6 |  |
| ARRAY_INTERSECTION | missing |  | 6 | DataFusion array functions; positions are 0-based in Snowflake, 1-based in DataFusion |
| ARRAY_MAX | missing |  | 6 | DataFusion array functions; positions are 0-based in Snowflake, 1-based in DataFusion |
| ARRAY_MIN | missing |  | 6 | DataFusion array functions; positions are 0-based in Snowflake, 1-based in DataFusion |
| ARRAY_POSITION | missing |  | 6 | DataFusion array functions; positions are 0-based in Snowflake, 1-based in DataFusion |
| ARRAY_PREPEND | missing |  | 6 | DataFusion array functions; positions are 0-based in Snowflake, 1-based in DataFusion |
| ARRAY_REMOVE | missing |  | 6 | DataFusion array functions; positions are 0-based in Snowflake, 1-based in DataFusion |
| ARRAY_REMOVE_AT | missing |  | 6 |  |
| ARRAY_REPEAT | missing |  | 6 | DataFusion array functions; positions are 0-based in Snowflake, 1-based in DataFusion |
| ARRAY_REVERSE | missing |  | 6 | DataFusion array functions; positions are 0-based in Snowflake, 1-based in DataFusion |
| ARRAY_SIZE | exists |  |  |  |
| ARRAY_SLICE | differs |  |  | mapped to DataFusion array_slice (1-based, end included); Snowflake is 0-based, end excluded; needs a test |
| ARRAY_SORT | differs |  |  | Snowflake takes BOOLEAN sort_ascending, nulls_first; DataFusion takes text; needs a test |
| ARRAY_TO_STRING | exists |  |  |  |
| AS_ARRAY | missing |  | 6 | VARIANT value of that type, else NULL |
| AS_BINARY | missing |  | 6 | VARIANT value of that type, else NULL |
| AS_BOOLEAN | missing |  | 6 | VARIANT value of that type, else NULL |
| AS_CHAR | missing |  | 6 | VARIANT value of that type, else NULL |
| AS_DATE | missing |  | 6 | VARIANT value of that type, else NULL |
| AS_DECIMAL | missing |  | 6 | VARIANT value of that type, else NULL |
| AS_DOUBLE | missing |  | 6 | VARIANT value of that type, else NULL |
| AS_INTEGER | missing |  | 6 | VARIANT value of that type, else NULL |
| AS_NUMBER | missing |  | 6 | VARIANT value of that type, else NULL |
| AS_OBJECT | missing |  | 6 | VARIANT value of that type, else NULL |
| AS_REAL | missing |  | 6 | VARIANT value of that type, else NULL |
| AS_TIME | missing |  | 6 | the VARIANT value if it is a TIME, else NULL |
| AS_TIMESTAMP_LTZ | out of scope | — |  | LakeSpace has no TIMESTAMP_LTZ type |
| AS_TIMESTAMP_NTZ | missing |  | 6 | VARIANT value of that type, else NULL |
| AS_TIMESTAMP_TZ | missing |  | 6 | VARIANT value of that type, else NULL |
| AS_VARCHAR | missing |  | 6 | VARIANT value of that type, else NULL |
| CHECK_JSON | missing |  | 6 |  |
| CHECK_XML | design | — |  | XML values are not in the LakeSpace type system |
| FILTER | design | — |  | lambdas and semantic-view metrics: LakeSpace SQL has no lambda syntax (validator rejects it) |
| GET | refused | — |  | takes a key or index, not a path like GET_PATH |
| GET_IGNORE_CASE | missing |  | 6 |  |
| GET_PATH | exists |  |  |  |
| IS_ARRAY | exists |  |  |  |
| IS_BINARY | exists |  |  |  |
| IS_BOOLEAN | exists |  |  |  |
| IS_CHAR | spelling | IS_VARCHAR |  |  |
| IS_DATE | exists |  |  |  |
| IS_DATE_VALUE | spelling | IS_DATE |  |  |
| IS_DECIMAL | exists |  |  |  |
| IS_DOUBLE | exists |  |  |  |
| IS_INTEGER | exists |  |  |  |
| IS_OBJECT | exists |  |  |  |
| IS_REAL | spelling | IS_DOUBLE |  |  |
| IS_TIME | exists |  |  |  |
| IS_TIMESTAMP_LTZ | out of scope | — |  | LakeSpace has no TIMESTAMP_LTZ type |
| IS_TIMESTAMP_NTZ | exists |  |  |  |
| IS_TIMESTAMP_TZ | exists |  |  |  |
| IS_VARCHAR | exists |  |  |  |
| JSON_EXTRACT_PATH_TEXT | spelling | GET_PATH | S | still refused: GET_PATH returns a VARIANT, this returns text; needs its own lowering |
| MAP_CAT | design | — |  | LakeSpace has no MAP type in ADR-002 §2 |
| MAP_CONSTRUCT | design | — |  | LakeSpace has no MAP type in ADR-002 §2 |
| MAP_CONTAINS_KEY | design | — |  | LakeSpace has no MAP type in ADR-002 §2 |
| MAP_DELETE | design | — |  | LakeSpace has no MAP type in ADR-002 §2 |
| MAP_ENTRIES | design | — |  | LakeSpace has no MAP type in ADR-002 §2 |
| MAP_INSERT | design | — |  | LakeSpace has no MAP type in ADR-002 §2 |
| MAP_KEYS | design | — |  | LakeSpace has no MAP type in ADR-002 §2 |
| MAP_PICK | design | — |  | LakeSpace has no MAP type in ADR-002 §2 |
| MAP_SIZE | design | — |  | LakeSpace has no MAP type in ADR-002 §2 |
| OBJECT_CONSTRUCT | exists |  |  |  |
| OBJECT_CONSTRUCT_KEEP_NULL | spelling | OBJECT_CONSTRUCT |  | like OBJECT_CONSTRUCT but keeps NULL values |
| OBJECT_CONSTRUCT_KEEP_NULL_STRUCTURED | design | — |  | structured ARRAY/OBJECT types vs VARIANT; LakeSpace has ARRAY(T) and STRUCT |
| OBJECT_DELETE | exists |  |  |  |
| OBJECT_INSERT | exists |  |  |  |
| OBJECT_KEYS | exists |  |  |  |
| OBJECT_PICK | missing |  | 6 |  |
| PARSE_JSON | exists |  |  |  |
| PARSE_XML | design | — |  | XML values are not in the LakeSpace type system |
| PROMPT | out of scope | — |  | Cortex prompt object |
| REDUCE | design | — |  | lambdas and semantic-view metrics: LakeSpace SQL has no lambda syntax (validator rejects it) |
| STRIP_NULL_VALUE | missing |  | 6 |  |
| TRANSFORM | design | — |  | lambdas and semantic-view metrics: LakeSpace SQL has no lambda syntax (validator rejects it) |
| TRY_PARSE_JSON | exists |  |  |  |
| TYPEOF | spelling | VARIANT_TYPE |  |  |
| XMLGET | design | — |  | XML values are not in the LakeSpace type system |

## Vector (10)

| Function | Status | LakeSpace | Batch | Note |
| --- | --- | --- | --- | --- |
| VECTOR_AVG | missing |  | 6 | element-wise aggregates |
| VECTOR_COSINE_SIMILARITY | exists |  |  |  |
| VECTOR_INNER_PRODUCT | missing |  | 6 | DataFusion inner_product / array_normalize; L1 via array arithmetic |
| VECTOR_L1_DISTANCE | missing |  | 6 | DataFusion inner_product / array_normalize; L1 via array arithmetic |
| VECTOR_L2_DISTANCE | exists |  |  |  |
| VECTOR_MAX | missing |  | 6 | element-wise aggregates |
| VECTOR_MIN | missing |  | 6 | element-wise aggregates |
| VECTOR_NORMALIZE | missing |  | 6 | DataFusion inner_product / array_normalize; L1 via array arithmetic |
| VECTOR_SUM | missing |  | 6 | element-wise aggregates |
| VECTOR_TRUNCATE | missing |  | 6 | DataFusion inner_product / array_normalize; L1 via array arithmetic |

## Data generation (9)

| Function | Status | LakeSpace | Batch | Note |
| --- | --- | --- | --- | --- |
| NORMAL | missing |  | 4 | Snowflake generators take a seed (gen) argument; volatile |
| RANDOM | differs |  |  | mapped to DataFusion random(): a DOUBLE in 0..1; Snowflake RANDOM([seed]) returns a 64-bit integer |
| RANDSTR | missing |  | 4 | Snowflake generators take a seed (gen) argument; volatile |
| SEQ1 | design | — |  | sequence values are tied to GENERATOR row order |
| SEQ2 | design | — |  | sequence values are tied to GENERATOR row order |
| SEQ4 | design | — |  | sequence values are tied to GENERATOR row order |
| SEQ8 | design | — |  | sequence values are tied to GENERATOR row order |
| UNIFORM | missing |  | 4 | Snowflake generators take a seed (gen) argument; volatile |
| ZIPF | missing |  | 4 | Snowflake generators take a seed (gen) argument; volatile |

## Context (42)

| Function | Status | LakeSpace | Batch | Note |
| --- | --- | --- | --- | --- |
| ALL_USER_NAMES | out of scope | — |  | Snowflake account, organization or application concepts LakeSpace does not have |
| CURRENT_ACCOUNT | out of scope | — |  | Snowflake account, organization or application concepts LakeSpace does not have |
| CURRENT_ACCOUNT_NAME | out of scope | — |  | Snowflake account, organization or application concepts LakeSpace does not have |
| CURRENT_AVAILABLE_ROLES | design | — |  | session/context values: which ones may be read, and whether policies may use them, is a governance decision |
| CURRENT_CLIENT | out of scope | — |  | Snowflake account, organization or application concepts LakeSpace does not have |
| CURRENT_DATABASE | exists |  |  |  |
| CURRENT_DATE | exists |  |  |  |
| CURRENT_IP_ADDRESS | design | — |  | session/context values: which ones may be read, and whether policies may use them, is a governance decision |
| CURRENT_ORGANIZATION_NAME | out of scope | — |  | Snowflake account, organization or application concepts LakeSpace does not have |
| CURRENT_ORGANIZATION_USER | out of scope | — |  | Snowflake account, organization or application concepts LakeSpace does not have |
| CURRENT_REGION | out of scope | — |  | Snowflake account, organization or application concepts LakeSpace does not have |
| CURRENT_ROLE | exists |  |  |  |
| CURRENT_ROLE_TYPE | design | — |  | session/context values: which ones may be read, and whether policies may use them, is a governance decision |
| CURRENT_SCHEMA | exists |  |  |  |
| CURRENT_SCHEMAS | design | — |  | session/context values: which ones may be read, and whether policies may use them, is a governance decision |
| CURRENT_SECONDARY_ROLES | refused | — |  | returns the secondary roles list; LakeSpace has no secondary roles |
| CURRENT_SESSION | design | — |  | session/context values: which ones may be read, and whether policies may use them, is a governance decision |
| CURRENT_STATEMENT | design | — |  | session/context values: which ones may be read, and whether policies may use them, is a governance decision |
| CURRENT_TIME | missing |  | 1 | CAST(CURRENT_TIMESTAMP AS TIME) in the session time zone |
| CURRENT_TIMESTAMP | exists |  |  |  |
| CURRENT_TRANSACTION | design | — |  | session/context values: which ones may be read, and whether policies may use them, is a governance decision |
| CURRENT_USER | exists |  |  |  |
| CURRENT_VERSION | out of scope | — |  | Snowflake account, organization or application concepts LakeSpace does not have |
| CURRENT_WAREHOUSE | out of scope | — |  | Snowflake account, organization or application concepts LakeSpace does not have |
| GETDATE | spelling | CURRENT_TIMESTAMP |  |  |
| GETVARIABLE | design | — |  | session/context values: which ones may be read, and whether policies may use them, is a governance decision |
| GET_CONDITION_QUERY_UUID | out of scope | — |  | Snowflake account, organization or application concepts LakeSpace does not have |
| INVOKER_ROLE | design | — |  | session/context values: which ones may be read, and whether policies may use them, is a governance decision |
| INVOKER_SHARE | out of scope | — |  | Snowflake account, organization or application concepts LakeSpace does not have |
| IS_APPLICATION_ROLE_IN_SESSION | out of scope | — |  | Snowflake account, organization or application concepts LakeSpace does not have |
| IS_DATABASE_ROLE_IN_SESSION | out of scope | — |  | Snowflake account, organization or application concepts LakeSpace does not have |
| IS_GRANTED_TO_INVOKER_ROLE | design | — |  | session/context values: which ones may be read, and whether policies may use them, is a governance decision |
| IS_INSTANCE_ROLE_IN_SESSION | out of scope | — |  | Snowflake account, organization or application concepts LakeSpace does not have |
| IS_ORGANIZATION_USER_GROUP_IN_SESSION | out of scope | — |  | Snowflake account, organization or application concepts LakeSpace does not have |
| IS_ROLE_IN_SESSION | refused | — |  | returns BOOLEAN for a given role; not the same as CURRENT_ROLE |
| LAST_QUERY_ID | refused | — |  | returns the previous statement's id; CURRENT_QUERY_ID is the current one's |
| LAST_TRANSACTION | design | — |  | session/context values: which ones may be read, and whether policies may use them, is a governance decision |
| LOCALTIME | spelling | CURRENT_TIME | 1 | after batch 1 |
| LOCALTIMESTAMP | spelling | CURRENT_TIMESTAMP |  |  |
| POLICY_CONTEXT | out of scope | — |  | Snowflake account, organization or application concepts LakeSpace does not have |
| SYSDATE | spelling | CURRENT_TIMESTAMP |  |  |
| SYSTIMESTAMP | spelling | CURRENT_TIMESTAMP |  |  |

## Encryption (6)

| Function | Status | LakeSpace | Batch | Note |
| --- | --- | --- | --- | --- |
| DECRYPT | design | — |  | passphrases and keys in SQL text: secret handling and audit redaction need a design |
| DECRYPT_RAW | design | — |  | passphrases and keys in SQL text: secret handling and audit redaction need a design |
| ENCRYPT | design | — |  | passphrases and keys in SQL text: secret handling and audit redaction need a design |
| ENCRYPT_RAW | design | — |  | passphrases and keys in SQL text: secret handling and audit redaction need a design |
| TRY_DECRYPT | design | — |  | passphrases and keys in SQL text: secret handling and audit redaction need a design |
| TRY_DECRYPT_RAW | design | — |  | passphrases and keys in SQL text: secret handling and audit redaction need a design |

## Table functions (22)

| Function | Status | LakeSpace | Batch | Note |
| --- | --- | --- | --- | --- |
| APPLICATION_CONFIGURATION_VALUE_HISTORY | out of scope | — |  | Snowflake account metadata; LakeSpace exposes its own metadata views |
| CUMULATIVE_PRIVACY_LOSSES | out of scope | — |  | Snowflake account metadata; LakeSpace exposes its own metadata views |
| ESTIMATE_HYBRID_TABLE_STORAGE_USAGE | out of scope | — |  | Snowflake account metadata; LakeSpace exposes its own metadata views |
| FLATTEN | exists |  |  |  |
| GENERATOR | design | — |  | table function; ROWCOUNT/TIMELIMIT arguments |
| GET_CONTACTS | out of scope | — |  | Snowflake account metadata; LakeSpace exposes its own metadata views |
| GET_JOB_HISTORY | out of scope | — |  | Snowflake account metadata; LakeSpace exposes its own metadata views |
| GET_OBJECT_REFERENCES | out of scope | — |  | Snowflake account metadata; LakeSpace exposes its own metadata views |
| GET_SPARK_APPLICATION_HISTORY | out of scope | — |  | Snowflake account metadata; LakeSpace exposes its own metadata views |
| GET_TABLE_VERSIONS | out of scope | — |  | Snowflake account metadata; LakeSpace exposes its own metadata views |
| GET_TABLE_VERSION_REFS | out of scope | — |  | Snowflake account metadata; LakeSpace exposes its own metadata views |
| ICEBERG_TABLE_FILES | out of scope | — |  | Snowflake account metadata; LakeSpace exposes its own metadata views |
| ICEBERG_TABLE_FILE_REGISTRATION_HISTORY | out of scope | — |  | Snowflake account metadata; LakeSpace exposes its own metadata views |
| ICEBERG_TABLE_SNAPSHOT_REFRESH_HISTORY | out of scope | — |  | Snowflake account metadata; LakeSpace exposes its own metadata views |
| INFER_SCHEMA | design | — |  | table functions over stages, earlier results or dynamic SQL; each needs its own design |
| REPLICATION_GROUP_LAG_HISTORY | out of scope | — |  | Snowflake account metadata; LakeSpace exposes its own metadata views |
| REST_EVENT_HISTORY | out of scope | — |  | Snowflake account metadata; LakeSpace exposes its own metadata views |
| RESULT_SCAN | design | — |  | table functions over stages, earlier results or dynamic SQL; each needs its own design |
| SEMANTIC_VIEW_MATERIALIZATION_REFRESH_HISTORY | out of scope | — |  | Snowflake account metadata; LakeSpace exposes its own metadata views |
| STORAGE_LIFECYCLE_POLICY_HISTORY | out of scope | — |  | Snowflake account metadata; LakeSpace exposes its own metadata views |
| TO_QUERY | design | — |  | table functions over stages, earlier results or dynamic SQL; each needs its own design |
| VALIDATE | out of scope | — |  | Snowflake account metadata; LakeSpace exposes its own metadata views |
