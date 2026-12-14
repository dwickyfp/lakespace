# Snowflake built-in functions in LakeSpace SQL

This file tracks every Snowflake built-in SQL function that is in scope for LakeSpace, with its status in the LakeSpace engine (`engine/crates/lakespace-sql`). Use it to plan and review work on function compatibility.

- Snowflake source: the Snowflake "All functions" reference page, read in December 2026. Out of the list before counting: Information Schema, geospatial, system, Cortex/AI, notification and data metric functions. Grouped entries such as `YEAR*` are split into one row per name: 524 rows.
- LakeSpace baseline: `main` at `ed72f8b` (`src/functions.rs`, `src/plan/functions.rs`), DataFusion 56.

## Statuses

| Status | Count | Meaning |
| --- | --- | --- |
| exists | 195 | Same name and behaviour in LakeSpace. |
| differs | 30 | Same name, different arguments or results. The note says how. |
| spelling | 72 | A Snowflake spelling of a LakeSpace function. Accepted under the spelling decision below. The LakeSpace column is the canonical function it maps to. |
| missing | 77 | Not in LakeSpace yet. The batch column says when it is planned. |
| design | 104 | Needs a design decision before it can be built. |
| refused | 7 | A Snowflake spelling that stays refused because its Snowflake meaning differs from the LakeSpace function its hint points to. |
| out of scope | 39 | Snowflake account, organization or product concepts that LakeSpace does not have. |

LakeSpace column: blank means the same name as the Snowflake function, `—` means none. Batch column: blank when the row needs no more work, `S` = the spelling change, `1`–`6` = function batches. Batches: 1 date and time, 2 string, regex, hash and encoding, 3 conversion, 4 numeric, bitwise, conditional and data generation, 5 aggregate and window, 6 semi-structured, array and vector.

## Spelling decision (2026-12-14)

ADR-002 §4 rule 1 becomes "one canonical name plus Snowflake-compatible spellings". Snowflake spellings such as `YEAR(t)`, `DATEADD`, `NVL` and `TO_CHAR` are accepted and lowered to the canonical function. Spellings from other dialects, such as `DATE_FORMAT`, `STRFTIME`, `MID`, `LCASE`, `NOW` and `TODAY`, stay refused with `LAKESPACE_SYNONYM_NOT_ALLOWED`. Six Snowflake spellings stay refused for now (seven with `LAST_QUERY_ID`), because their Snowflake meaning differs from the function the hint points to: `SHA1`, `STRTOK`, `GET`, `IS_ROLE_IN_SESSION`, `CURRENT_SECONDARY_ROLES` and `UUID_STRING` with arguments. A spelling with different arguments or NULL rules (for example `DECODE`, `MONTHS_BETWEEN`, `DIV0NULL`) gets its own lowering with Snowflake semantics, not a plain rename.

Implementation order: after the current performance work, on the same branch. The spelling change (batch `S`) landed on 14 December 2026, except `JSON_EXTRACT_PATH_TEXT`; batch 1 (date and time) landed the same day, and batch 2 (string, regular expression, hash and encoding) after it: `JAROWINKLER_SIMILARITY` went to design, `MD5_NUMBER` out of scope, and the two table functions `SPLIT_TO_TABLE` and `STRTOK_SPLIT_TO_TABLE` to batch 6 with FLATTEN. Batch 3 (conversion) and batch 4 (numeric, bitwise, conditional and data generation) followed. `LAST_QUERY_ID` stays refused: it returns the previous statement's id, not the current one.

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
| DATE_PART | differs |  |  | Snowflake's units, DAYOFWEEK, DAYOFWEEKISO, DAYOFYEAR, WEEKISO, YEAROFWEEK(ISO) and EPOCH_* included (batch 1); WEEK and DAYOFWEEK ignore the WEEK_START and WEEK_OF_YEAR_POLICY session parameters (their defaults); unit abbreviations (DOW, DOY, EPOCH) are not accepted |
| DATE_TRUNC | exists |  |  |  |
| DAY | spelling | DATE_PART |  | DATE_PART(DAY, t) |
| DAYNAME | exists |  |  |  |
| DAYOFMONTH | spelling | DATE_PART |  | DATE_PART(DAY, t) |
| DAYOFWEEK | spelling | DATE_PART |  | DATE_PART(DAYOFWEEK, t), Sunday is 0 |
| DAYOFWEEKISO | spelling | DATE_PART |  | DATE_PART(DAYOFWEEKISO, t) |
| DAYOFYEAR | spelling | DATE_PART |  | DATE_PART(DAYOFYEAR, t) |
| EXTRACT | spelling | DATE_PART |  | EXTRACT(unit FROM t) lowered to DATE_PART |
| HOUR | spelling | DATE_PART |  | DATE_PART(HOUR, t) |
| LAST_DAY | exists |  |  |  |
| LAST_SUCCESSFUL_SCHEDULED_TIME | out of scope | — |  | alert scheduling context; LakeSpace tasks have their own context |
| MINUTE | spelling | DATE_PART |  | DATE_PART(MINUTE, t) |
| MONTH | spelling | DATE_PART |  | DATE_PART(MONTH, t) |
| MONTHNAME | exists |  |  |  |
| MONTHS_BETWEEN | spelling | DATE_DIFF |  | returns DOUBLE with Snowflake fractional-month rule; not DATE_DIFF |
| NEXT_DAY | exists |  |  |  |
| PREVIOUS_DAY | exists |  |  |  |
| QUARTER | spelling | DATE_PART |  | DATE_PART(QUARTER, t) |
| SCHEDULED_TIME | out of scope | — |  | alert scheduling context; LakeSpace tasks have their own context |
| SECOND | spelling | DATE_PART |  | DATE_PART(SECOND, t) |
| TIMEADD | spelling | DATE_ADD |  |  |
| TIMEDIFF | spelling | DATE_DIFF |  |  |
| TIMESTAMPADD | spelling | DATE_ADD |  |  |
| TIMESTAMPDIFF | spelling | DATE_DIFF |  |  |
| TIMESTAMP_FROM_PARTS | exists |  |  |  |
| TIME_FROM_PARTS | exists |  |  | minutes, seconds and nanoseconds carry over; a time outside one day fails |
| TIME_SLICE | design | — |  | Snowflake puts the unit last: TIME_SLICE(t, n, 'HOUR'); ADR-002 rule 3 puts units first |
| WEEK | spelling | DATE_PART |  | DATE_PART(WEEK, t) |
| WEEKISO | spelling | DATE_PART |  | DATE_PART(WEEKISO, t) |
| WEEKOFYEAR | spelling | DATE_PART |  | DATE_PART(WEEK, t) |
| YEAR | spelling | DATE_PART |  | DATE_PART(YEAR, t) |
| YEAROFWEEK | spelling | DATE_PART |  | DATE_PART(YEAROFWEEK, t); follows the ISO week, as WEEK does |
| YEAROFWEEKISO | spelling | DATE_PART |  | DATE_PART(YEAROFWEEKISO, t) |

## String and binary (82)

| Function | Status | LakeSpace | Batch | Note |
| --- | --- | --- | --- | --- |
| ASCII | exists |  |  | code point of the first character; 0 for an empty string |
| BASE64_DECODE_BINARY | exists |  |  | padding required; line breaks skipped |
| BASE64_DECODE_STRING | exists |  |  | padding required; line breaks skipped; the text must be UTF-8 |
| BASE64_ENCODE | exists |  |  | padded; max_line_length and alphabet as in Snowflake |
| BIT_LENGTH | exists |  |  | UTF-8 bytes of a string, or a binary value's, times 8 |
| CHAR | spelling | CHR |  | CHR(n) |
| CHARINDEX | spelling | POSITION |  | CHARINDEX(sub, s [, start]) |
| CHR | exists |  |  | 0 is the NUL character; an invalid code point fails |
| COLLATE | design | — |  | collation is not in ADR-002; needs a design |
| COLLATION | design | — |  | collation is not in ADR-002; needs a design |
| COMPRESS | design | — |  | which codecs (SNAPPY, ZLIB, ZSTD, BZ2) to support |
| CONCAT | exists |  |  |  |
| CONCAT_WS | spelling | ARRAY_TO_STRING |  | NULL if any argument is NULL, else the values joined by the separator |
| CONTAINS | exists |  |  |  |
| DECOMPRESS_BINARY | design | — |  | which codecs (SNAPPY, ZLIB, ZSTD, BZ2) to support |
| DECOMPRESS_STRING | design | — |  | which codecs (SNAPPY, ZLIB, ZSTD, BZ2) to support |
| EDITDISTANCE | exists |  |  | levenshtein over characters; a negative bound counts as 0 |
| ENDSWITH | spelling | ENDS_WITH |  |  |
| FORMAT_STRING_TEMPLATE | design | — |  | template syntax and escaping need a design |
| HEX_DECODE_BINARY | exists |  |  | either case |
| HEX_DECODE_STRING | exists |  |  | either case; the text must be UTF-8 |
| HEX_ENCODE | exists |  |  | upper case unless case is 0 |
| ILIKE | exists |  |  | syntax |
| ILIKE ANY | exists |  |  | syntax; ANY/ALL forms need a test |
| INITCAP | exists |  |  |  |
| INSERT | exists |  |  | OVERLAY; NULL when any argument is NULL |
| JAROWINKLER_SIMILARITY | design | — |  | Snowflake's documented results fit no standard Jaro-Winkler (window, transpositions, prefix length, rounding); needs a Snowflake instance to check against |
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
| MD5_NUMBER | out of scope | — |  | obsolete in Snowflake; a signed 128-bit value does not fit DECIMAL(38, 0); use MD5_NUMBER_LOWER64 and MD5_NUMBER_UPPER64 |
| MD5_NUMBER_LOWER64 | exists |  |  | DECIMAL(20, 0) |
| MD5_NUMBER_UPPER64 | exists |  |  | DECIMAL(20, 0) |
| OCTET_LENGTH | exists |  |  | UTF-8 bytes of a string, or a binary value's |
| PARSE_IP | design | — |  | needs an IP address type or a VARIANT result shape |
| PARSE_URL | exists |  |  | VARIANT object; LakeSpace's own parser, matching Snowflake's examples |
| POSITION | exists |  |  |  |
| REPEAT | exists |  |  |  |
| REPLACE | exists |  |  |  |
| REVERSE | exists |  |  |  |
| RIGHT | exists |  |  |  |
| RPAD | exists |  |  |  |
| RTRIM | exists |  |  |  |
| RTRIMMED_LENGTH | exists |  |  | LENGTH(RTRIM(s)): trailing blanks |
| SEARCH | design | — |  | full-text search semantics and its index (search optimization) are not designed |
| SEARCH_IP | design | — |  | full-text search semantics and its index (search optimization) are not designed |
| SHA1 | refused | — |  | Snowflake SHA1 is SHA-1; the current hint points to SHA2(x, 256), a different hash |
| SHA1_BINARY | design | — |  | the _HEX forms are spellings of MD5/SHA2 (rejected under ADR-002 §4 rule 1); _BINARY forms return BINARY and are new |
| SHA1_HEX | design | — |  | the _HEX forms are spellings of MD5/SHA2 (rejected under ADR-002 §4 rule 1); _BINARY forms return BINARY and are new |
| SHA2 | exists |  |  |  |
| SHA2_BINARY | design | — |  | the _HEX forms are spellings of MD5/SHA2 (rejected under ADR-002 §4 rule 1); _BINARY forms return BINARY and are new |
| SHA2_HEX | design | — |  | the _HEX forms are spellings of MD5/SHA2 (rejected under ADR-002 §4 rule 1); _BINARY forms return BINARY and are new |
| SOUNDEX | exists |  |  | American Soundex; only ASCII letters count |
| SOUNDEX_P123 | exists |  |  | keeps a second letter coded like the first |
| SPACE | exists |  |  | REPEAT(' ', n) |
| SPLIT | differs |  |  | returns ARRAY(VARCHAR); Snowflake returns an ARRAY of VARIANT |
| SPLIT_PART | exists |  |  |  |
| SPLIT_TO_TABLE | missing |  | 6 | table function; built with FLATTEN's lateral planning in batch 6 |
| STARTSWITH | spelling | STARTS_WITH |  |  |
| STRTOK | refused | — |  | splits on any of a set of delimiter characters; SPLIT_PART splits on a whole string |
| STRTOK_SPLIT_TO_TABLE | missing |  | 6 | table function; built with FLATTEN's lateral planning in batch 6 |
| STRTOK_TO_ARRAY | exists |  |  | returns ARRAY(VARCHAR), as SPLIT does |
| SUBSTR | spelling | SUBSTRING |  |  |
| SUBSTRING | exists |  |  |  |
| TRANSLATE | exists |  |  | a target longer than the source fails, as in Snowflake |
| TRIM | exists |  |  |  |
| TRY_BASE64_DECODE_BINARY | exists |  |  | NULL for undecodable input; an invalid alphabet still fails |
| TRY_BASE64_DECODE_STRING | exists |  |  | NULL for undecodable input; an invalid alphabet still fails |
| TRY_HEX_DECODE_BINARY | exists |  |  | NULL for undecodable input |
| TRY_HEX_DECODE_STRING | exists |  |  | NULL for undecodable input |
| UNICODE | exists |  |  | code point of the first character; 0 for an empty string |
| UPPER | exists |  |  |  |
| UUID_STRING | refused | — |  | UUID_STRING() is UUID_RANDOM, but UUID_STRING(uuid, name) builds a v5 UUID; accept the 0-argument form only or keep refused |

## Regular expressions (8)

| Function | Status | LakeSpace | Batch | Note |
| --- | --- | --- | --- | --- |
| REGEXP | spelling | REGEXP_LIKE |  | operator form of REGEXP_LIKE |
| REGEXP_COUNT | exists |  |  |  |
| REGEXP_INSTR | exists |  |  | Snowflake's arguments; Rust regex syntax |
| REGEXP_LIKE | differs |  |  | matches anywhere in the string; Snowflake matches the whole string |
| REGEXP_REPLACE | exists |  |  |  |
| REGEXP_SUBSTR | exists |  |  |  |
| REGEXP_SUBSTR_ALL | exists |  |  | Snowflake's arguments; Rust regex syntax; ARRAY(VARCHAR) |
| RLIKE | spelling | REGEXP_LIKE |  |  |

## Conversion (41)

| Function | Status | LakeSpace | Batch | Note |
| --- | --- | --- | --- | --- |
| CAST | exists |  |  |  |
| DATE | design | — |  | a spelling of TO_DATE; also clashes with the DATE literal keyword |
| TIME | spelling | TO_TIME |  | renamed where a value starts; TIME stays a type in a column, CAST or :: |
| TO_ARRAY | differs |  |  | an ARRAY as it is, other values as one element; on a VARIANT the result is a VARIANT holding an array |
| TO_BINARY | differs |  |  | HEX (default), BASE64 or UTF-8 as a literal; no BINARY_INPUT_FORMAT parameter and no VARIANT argument |
| TO_BOOLEAN | exists |  |  | Snowflake's words in any case; any number but 0 is true; NaN and infinity fail |
| TO_CHAR | spelling | TO_VARCHAR |  |  |
| TO_DATE | differs |  |  | strftime formats, not Snowflake format models |
| TO_DECFLOAT | design | — |  | LakeSpace has no DECFLOAT type |
| TO_DECIMAL | spelling | CAST |  | same as TO_NUMBER |
| TO_DOUBLE | differs |  |  | a cast; a format argument is refused as not supported yet, as for TO_NUMBER |
| TO_IPADDRESS | design | — |  | needs an IP address type or a VARIANT result shape |
| TO_JSON | exists |  |  |  |
| TO_NUMBER | spelling | CAST |  | CAST(x AS DECIMAL(p, s)), default (38, 0) |
| TO_NUMERIC | spelling | CAST |  | same as TO_NUMBER |
| TO_OBJECT | differs |  |  | returns a VARIANT holding the object (LakeSpace has no OBJECT type) |
| TO_TIME | exists |  |  | the format is strftime, as TO_DATE |
| TO_TIMESTAMP | differs |  |  | strftime formats, not Snowflake format models |
| TO_TIMESTAMP_LTZ | spelling | TO_TIMESTAMPTZ |  |  |
| TO_TIMESTAMP_NTZ | spelling | TO_TIMESTAMP |  |  |
| TO_TIMESTAMP_TZ | design | — |  | spellings of TO_TIMESTAMPTZ / TO_TIMESTAMP (the plain forms are already rejected with a hint) |
| TO_UUID | exists |  |  | a cast; lower-case hyphenated; braced, simple and URN forms are accepted too |
| TO_VARCHAR | differs |  |  | strftime formats (%Y-%m-%d), not Snowflake format models (YYYY-MM-DD) |
| TO_VARIANT | exists |  |  | the cast to VARIANT |
| TO_XML | design | — |  | XML values are not in the LakeSpace type system |
| TRY_CAST | exists |  |  |  |
| TRY_TO_BINARY | exists |  |  | NULL for undecodable text and for an unknown format |
| TRY_TO_BOOLEAN | exists |  |  | text only; NULL for other words |
| TRY_TO_DATE | differs |  |  | strftime formats, not Snowflake format models |
| TRY_TO_DECFLOAT | design | — |  | LakeSpace has no DECFLOAT type |
| TRY_TO_DECIMAL | spelling | TRY_CAST |  | same as TRY_TO_NUMBER |
| TRY_TO_DOUBLE | differs |  |  | TRY_CAST; a format argument is refused as not supported yet |
| TRY_TO_IPADDRESS | design | — |  | needs an IP address type or a VARIANT result shape |
| TRY_TO_NUMBER | spelling | TRY_CAST |  | TRY_CAST(x AS DECIMAL(p, s)) |
| TRY_TO_NUMERIC | spelling | TRY_CAST |  | TRY_CAST(x AS DECIMAL(p, s)) |
| TRY_TO_TIME | exists |  |  | the format is strftime, as TO_DATE |
| TRY_TO_TIMESTAMP | differs |  |  | strftime formats, not Snowflake format models |
| TRY_TO_TIMESTAMP_LTZ | design | — |  | spellings of TO_TIMESTAMPTZ / TO_TIMESTAMP (the plain forms are already rejected with a hint) |
| TRY_TO_TIMESTAMP_NTZ | design | — |  | spellings of TO_TIMESTAMPTZ / TO_TIMESTAMP (the plain forms are already rejected with a hint) |
| TRY_TO_TIMESTAMP_TZ | design | — |  | spellings of TO_TIMESTAMPTZ / TO_TIMESTAMP (the plain forms are already rejected with a hint) |
| TRY_TO_UUID | exists |  |  | TRY_CAST to UUID |

## Conditional (26)

| Function | Status | LakeSpace | Batch | Note |
| --- | --- | --- | --- | --- |
| BETWEEN | exists |  |  | syntax |
| BOOLAND | exists |  |  | numbers rounded; SQL three-valued logic |
| BOOLNOT | exists |  |  | numbers rounded; SQL three-valued logic |
| BOOLOR | exists |  |  | numbers rounded; SQL three-valued logic |
| BOOLXOR | exists |  |  | numbers rounded; SQL three-valued logic |
| CASE | exists |  |  | syntax |
| COALESCE | exists |  |  |  |
| DECODE | spelling | CASE ... END |  | lowered to CASE; NULL matches NULL (unlike CASE) |
| GREATEST | exists |  |  |  |
| GREATEST_IGNORE_NULLS | exists |  |  | DataFusion's NULL-skipping greatest and least |
| IFF | exists |  |  |  |
| IFNULL | spelling | COALESCE |  |  |
| IN | exists |  |  | syntax |
| IS DISTINCT FROM | exists |  |  | syntax |
| IS NULL | exists |  |  | syntax |
| IS_NULL_VALUE | spelling | IS_VARIANT_NULL |  |  |
| LEAST | exists |  |  |  |
| LEAST_IGNORE_NULLS | exists |  |  | DataFusion's NULL-skipping greatest and least |
| NULLIF | exists |  |  |  |
| NULLIFZERO | spelling | NULLIF |  | NULLIF(x, 0) |
| NVL | spelling | COALESCE |  |  |
| NVL2 | spelling | IFF |  |  |
| REGR_VALX | exists |  |  | DOUBLE; NULL when either argument is NULL |
| REGR_VALY | exists |  |  | DOUBLE; NULL when either argument is NULL |
| ZEROIFNULL | spelling | COALESCE |  | COALESCE(x, 0) |
| [ NOT ] EQUAL_NULL | exists |  |  | syntax |

## Numeric (37)

| Function | Status | LakeSpace | Batch | Note |
| --- | --- | --- | --- | --- |
| ABS | exists |  |  |  |
| ACOS | exists |  |  | DataFusion's; DOUBLE; outside the domain NaN |
| ACOSH | exists |  |  | DataFusion's; DOUBLE; outside the domain NaN |
| ASIN | exists |  |  | DataFusion's; DOUBLE; outside the domain NaN |
| ASINH | exists |  |  | DataFusion's; DOUBLE; outside the domain NaN |
| ATAN | exists |  |  | DataFusion's; DOUBLE; outside the domain NaN |
| ATAN2 | exists |  |  | DataFusion's; DOUBLE; outside the domain NaN |
| ATANH | exists |  |  | DataFusion's; DOUBLE; outside the domain NaN |
| CBRT | exists |  |  | DataFusion's; DOUBLE; outside the domain NaN |
| CEIL | exists |  |  |  |
| COS | exists |  |  | DataFusion's; DOUBLE; outside the domain NaN |
| COSH | exists |  |  | DataFusion's; DOUBLE; outside the domain NaN |
| COT | exists |  |  | DataFusion's; DOUBLE; outside the domain NaN |
| DEGREES | exists |  |  | DataFusion's; DOUBLE; outside the domain NaN |
| DIV0 | spelling | IFF |  | IFF(d = 0, 0, n / d) |
| DIV0NULL | spelling | IFF |  | 0 when d is 0 or NULL, else n / d |
| EXP | exists |  |  |  |
| FACTORIAL | exists |  |  | 0 to 33; DECIMAL(38, 0) |
| FLOOR | exists |  |  |  |
| LN | exists |  |  |  |
| LOG | exists |  |  |  |
| MOD | exists |  |  |  |
| PI | exists |  |  | DataFusion's; DOUBLE; outside the domain NaN |
| POW | spelling | POWER |  |  |
| POWER | exists |  |  |  |
| RADIANS | exists |  |  | DataFusion's; DOUBLE; outside the domain NaN |
| ROUND | exists |  |  |  |
| SIGN | exists |  |  |  |
| SIN | exists |  |  | DataFusion's; DOUBLE; outside the domain NaN |
| SINH | exists |  |  | DataFusion's; DOUBLE; outside the domain NaN |
| SQRT | exists |  |  |  |
| SQUARE | exists |  |  | x * x as DOUBLE |
| TAN | exists |  |  | DataFusion's; DOUBLE; outside the domain NaN |
| TANH | exists |  |  | DataFusion's; DOUBLE; outside the domain NaN |
| TRUNC | differs |  |  | numbers only; TRUNC(date, unit) is rejected with a hint to DATE_TRUNC |
| TRUNCATE | spelling | TRUNC |  |  |
| WIDTH_BUCKET | exists |  |  | 0 below min, n + 1 at or above max |

## Bitwise (7)

| Function | Status | LakeSpace | Batch | Note |
| --- | --- | --- | --- | --- |
| BITAND | differs |  |  | integers only; BINARY arguments and padside are not supported yet |
| BITNOT | differs |  |  | integers only; BINARY arguments and padside are not supported yet |
| BITOR | differs |  |  | integers only; BINARY arguments and padside are not supported yet |
| BITSHIFTLEFT | differs |  |  | 64-bit BIGINT result (Snowflake: 128-bit); integers only |
| BITSHIFTRIGHT | differs |  |  | 64-bit BIGINT result (Snowflake: 128-bit); integers only |
| BITXOR | differs |  |  | integers only; BINARY arguments and padside are not supported yet |
| GETBIT | exists |  |  | positions 0 to 127; past 63 reads the sign of the 64-bit value |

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
| NORMAL | differs |  |  | a pure function of gen; the value for a given gen is LakeSpace's own, not Snowflake's |
| RANDOM | differs |  |  | mapped to DataFusion random(): a DOUBLE in 0..1; Snowflake RANDOM([seed]) returns a 64-bit integer |
| RANDSTR | differs |  |  | a pure function of gen; the value for a given gen is LakeSpace's own, not Snowflake's |
| SEQ1 | design | — |  | sequence values are tied to GENERATOR row order |
| SEQ2 | design | — |  | sequence values are tied to GENERATOR row order |
| SEQ4 | design | — |  | sequence values are tied to GENERATOR row order |
| SEQ8 | design | — |  | sequence values are tied to GENERATOR row order |
| UNIFORM | differs |  |  | a pure function of gen; the value for a given gen is LakeSpace's own, not Snowflake's |
| ZIPF | differs |  |  | a pure function of gen; the value for a given gen is LakeSpace's own, not Snowflake's |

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
| CURRENT_TIME | exists |  |  | the statement's CURRENT_TIMESTAMP in the session time zone |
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
| LOCALTIME | spelling | CURRENT_TIME |  |  |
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
