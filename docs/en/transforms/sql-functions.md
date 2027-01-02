# SQL Functions

> The Functions of SQL transform plugin

## String Functions

### ASCII

```ASCII(string) -> INT```

Returns the ```ASCII``` value of the first character in the string.

Example:

ASCII('Hi')

### BIT_LENGTH

```BIT_LENGTH(bytes) -> LONG```

Returns the number of bits in a binary string.

Example:

BIT_LENGTH(NAME)

### CHAR_LENGTH / LENGTH

```CHAR_LENGTH | LENGTH(string) -> LONG```

Returns the number of characters in a character string.

Example:

CHAR_LENGTH(NAME)

### OCTET_LENGTH

```OCTET_LENGTH(bytes) -> LONG```

Returns the number of bytes in a binary string.

Example:

OCTET_LENGTH(NAME)

### CHAR / CHR

```CHAR | CHR (int) -> STRING```

Returns the character that represents the ASCII value.

Example:

CHAR(65)

### CONCAT

```CONCAT(string, string[, string...]) -> STRING```

Combines strings. Unlike with the operator ```||```, **NULL** parameters are ignored, and do not cause the result to become **NULL**. If all parameters are NULL the result is an empty string.

Example:

CONCAT(NAME, '_')

### CONCAT_WS

```CONCAT_WS(separatorString, string, string[, string...]) -> STRING```

Combines strings with separator. If separator is **NULL** it is treated like an empty string. Other **NULL** parameters are ignored. Remaining **non-NULL** parameters, if any, are concatenated with the specified separator. If there are no remaining parameters the result is an empty string.

Example:

CONCAT_WS(',', NAME, '_')

### HEXTORAW

```HEXTORAW(string) -> STRING```

Converts a hex representation of a string to a string. 4 hex characters per string character are used.

Example:

HEXTORAW(DATA)

### RAWTOHEX

```RAWTOHEX(string | bytes) -> STRING```

Converts a string or bytes to the hex representation. 4 hex characters per string character are used.

Example:

RAWTOHEX(DATA)

### TO_BASE64

```TO_BASE64(value[, charset]) -> STRING```

Encodes a string or bytes to Base64.

The default charset is `UTF-8`. You can specify another charset.

For bytes input, the charset argument is not supported because the value is already raw bytes.

Returns **NULL** if value is **NULL**.

Example:

TO_BASE64(NAME)

TO_BASE64(NAME, 'UTF-16')

TO_BASE64(BINARY_PAYLOAD)

### FROM_BASE64

```FROM_BASE64(value[, charset]) -> STRING```

Decodes a Base64 string to text.

The default charset is `UTF-8`. You can specify another charset.

Returns **NULL** if value is **NULL**.

Example:

FROM_BASE64(ENCODED_NAME)

FROM_BASE64(TO_BASE64(NAME, 'UTF-16'), 'UTF-16')

### INSERT

```INSERT(originalString, startInt, lengthInt, addString) -> STRING```

Inserts an additional string into the original string at a specified start position. The length specifies the number of characters that are removed at the start position in the original string.

Example:

INSERT(NAME, 1, 1, ' ')

### LOWER / LCASE

```LOWER | LCASE(string) -> STRING```

Converts a string to lowercase.

Example:

LOWER(NAME)

### UPPER / UCASE

```UPPER | UCASE(string) -> STRING```

Converts a string to uppercase.

Example:

UPPER(NAME)

### LEFT

```LEFT(string, int) -> STRING```

Returns the leftmost number of characters.

Example:

LEFT(NAME, 3)

### RIGHT

```RIGHT(string, int) -> STRING```

Returns the rightmost number of characters.

Example:

RIGHT(NAME, 3)

### LOCATE / INSTR / POSITION

```LOCATE(searchString, string[, startInt]) -> INT```

```INSTR(string, searchString[, startInt]) -> INT```

```POSITION(searchString, string) -> INT```

Returns the location of a search string in a string. If a start position is used, the characters before it are ignored. If position is negative, the rightmost location is returned. 0 is returned if the search string is not found. Please note this function is case sensitive, even if the parameters are not.

Example:

LOCATE('.', NAME)

### LPAD

```LPAD(string, int[, string]) -> STRING```

Left pad the string to the specified length. If the length is shorter than the string, it will be truncated at the end. If the padding string is not set, spaces will be used.

Example:

LPAD(AMOUNT, 10, '*')

### RPAD

```RPAD(string, int[, string]) -> STRING```

Right pad the string to the specified length. If the length is shorter than the string, it will be truncated. If the padding string is not set, spaces will be used.

Example:

RPAD(TEXT, 10, '-')

### LTRIM

```LTRIM(string[, characterToTrimString]) -> STRING```

Removes all leading spaces or other specified characters from a string.

Example:

LTRIM(NAME)

### RTRIM

```RTRIM(string[, characterToTrimString]) -> STRING```

Removes all trailing spaces or other specified characters from a string.

Example:

RTRIM(NAME)

### TRIM

```TRIM(string[, characterToTrimString]) -> STRING```

Removes all leading spaces and trailing spaces or other specified characters from a string.

Example:

TRIM(NAME)

### REGEXP_REPLACE

```REGEXP_REPLACE(inputString, regexString, replacementString[, flagsString]) -> STRING```

Replaces each substring that matches a regular expression. For details, see the Java String.replaceAll() method. If any parameter is null (except optional flagsString parameter), the result is null.

Flags values are limited to 'i', 'c', 'n', 'm'. Other symbols cause exception. Multiple symbols could be used in one flagsString parameter (like 'im'). Later flags override first ones, for example 'ic' is equivalent to case sensitive matching 'c'.

'i' enables case insensitive matching (Pattern.CASE_INSENSITIVE)

'c' disables case insensitive matching (Pattern.CASE_INSENSITIVE)

'n' allows the period to match the newline character (Pattern.DOTALL)

'm' enables multiline mode (Pattern.MULTILINE)

Example:

REGEXP_REPLACE('Hello    World', ' +', ' ')
REGEXP_REPLACE('Hello WWWWorld', 'w+', 'W', 'i')

### REGEXP_LIKE

```REGEXP_LIKE(inputString, regexString[, flagsString]) -> BOOLEAN```

Matches string to a regular expression. For details, see the Java Matcher.find() method. If any parameter is null (except optional flagsString parameter), the result is null.

Flags values are limited to 'i', 'c', 'n', 'm'. Other symbols cause exception. Multiple symbols could be used in one flagsString parameter (like 'im'). Later flags override first ones, for example 'ic' is equivalent to case sensitive matching 'c'.

'i' enables case insensitive matching (Pattern.CASE_INSENSITIVE)

'c' disables case insensitive matching (Pattern.CASE_INSENSITIVE)

'n' allows the period to match the newline character (Pattern.DOTALL)

'm' enables multiline mode (Pattern.MULTILINE)

Example:

REGEXP_LIKE('Hello    World', '[A-Z ]*', 'i')

### REGEXP_SUBSTR

```REGEXP_SUBSTR(inputString, regexString[, positionInt, occurrenceInt, flagsString, groupInt]) -> STRING```

Matches string to a regular expression and returns the matched substring. For details, see the java.util.regex.Pattern and related functionality.

The parameter position specifies where in inputString the match should start. Occurrence indicates which occurrence of pattern in inputString to search for.

Flags values are limited to 'i', 'c', 'n', 'm'. Other symbols cause exception. Multiple symbols could be used in one flagsString parameter (like 'im'). Later flags override first ones, for example 'ic' is equivalent to case sensitive matching 'c'.

'i' enables case insensitive matching (Pattern.CASE_INSENSITIVE)

'c' disables case insensitive matching (Pattern.CASE_INSENSITIVE)

'n' allows the period to match the newline character (Pattern.DOTALL)

'm' enables multiline mode (Pattern.MULTILINE)

If the pattern has groups, the group parameter can be used to specify which group to return.

Example:

REGEXP_SUBSTR('2020-10-01', '\d{4}')
REGEXP_SUBSTR('2020-10-01', '(\d{4})-(\d{2})-(\d{2})', 1, 1, NULL, 2)

### REPEAT

```REPEAT(string, int) -> STRING```

Returns a string repeated some number of times.

Example:

REPEAT(NAME || ' ', 10)

### REPLACE

```REPLACE(string, searchString[, replacementString]) -> STRING```

Replaces all occurrences of a search string in a text with another string. If no replacement is specified, the search string is removed from the original string. If any parameter is null, the result is null.

Example:

REPLACE(NAME, ' ')

### SPLIT

```SPLIT(string, delimiterString) -> ARRAY<STRING>```

Split a string into an array.

Example:

select SPLIT(test,';') as arrays

### MURMUR64

```MURMUR64(string) -> LONG```

Calculate MurmurHash 128 for the input string and return the lower 64 bits as a long value. MurmurHash is a non-cryptographic hash function suitable for general hash-based lookup. This method returns a long value, or null if the input parameter is null.

Example:

MURMUR64('hello world')
MURMUR64(NAME)

### MD5

```MD5(string|binary) -> STRING```

Calculate the MD5 hash of the input string or binary value and return the result as a 32-character lowercase hexadecimal string, compatible with Hive's `md5` function. This method returns null if the input parameter is null.

Example:

MD5('hello world')
MD5(NAME)

### SOUNDEX

```SOUNDEX(string) -> STRING```

Returns a four character code representing the sound of a string. This method returns a string, or null if parameter is null. See https://en.wikipedia.org/wiki/Soundex for more information.

Example:

SOUNDEX(NAME)

### SPACE

```SPACE(int) -> STRING```

Returns a string consisting of a number of spaces.

Example:

SPACE(80)

### SUBSTRING / SUBSTR

```SUBSTRING | SUBSTR(string, startInt[, lengthInt ]) -> STRING```

Returns a substring of a string starting at a position. If the start index is negative, then the start index is relative to the end of the string. The length is optional.

Example:

CALL SUBSTRING('[Hello]', 2);
CALL SUBSTRING('hour', 3, 2);

### TO_CHAR

```TO_CHAR(value[, formatString]) -> STRING```

Oracle-compatible TO_CHAR function that can format a timestamp, a number, or text.

Example:

CALL TO_CHAR(SYS_TIME, 'yyyy-MM-dd HH:mm:ss')

### TRANSLATE

```TRANSLATE(value, searchString, replacementString) -> STRING```

Oracle-compatible TRANSLATE function that replaces a sequence of characters in a string with another set of characters.

Example:

CALL TRANSLATE('Hello world', 'eo', 'EO')

## Numeric Functions

### ABS

```ABS(numeric) -> NUMERIC (same type)```

Returns the absolute value of a specified value. The returned value is of the same data type as the parameter.

Note that TINYINT, SMALLINT, INT, and BIGINT data types cannot represent absolute values of their minimum negative values, because they have more negative values than positive. For example, for INT data type allowed values are from -2147483648 to 2147483647. ABS(-2147483648) should be 2147483648, but this value is not allowed for this data type. It leads to an exception. To avoid it cast argument of this function to a higher data type.

Example:

ABS(I)

### ACOS

```ACOS(numeric) -> DOUBLE```

Calculate the arc cosine. See also Java Math.acos.

Example:

ACOS(D)

### ARRAY_MAX

```ARRAY_MAX(ARRAY) -> type(array element)```

The MAX function returns the maximum value of the expression.

For the `Sql` transform with `engine = ZETA` (the default) or `INTERNAL`, integral
arrays (including BIGINT), DECIMAL arrays and mixtures of those values are
compared without conversion to floating point. This applies on Zeta, Flink and
Spark execution engines; the SQL engine option is separate from the execution
engine. The result retains the selected
element's type and, for DECIMAL, its scale. Null elements are ignored; a null,
empty or all-null array returns null. Equal values retain the first element.
FLOAT and DOUBLE arrays retain their existing ordering: NaN is greater than all
other values, and positive zero is greater than negative zero.
Arrays containing only Byte, Short, Integer and Long values use exact integral
comparison. If BigDecimal is also present, those integral values are compared as
exact decimals. If any Float, Double or other Number subtype (including
BigInteger) is present, the whole array retains the existing double-based
comparison and can lose precision for large or close values. This does not change
array construction, declared element types or input coercion.

Example:

ARRAY_MAX(I)

### ARRAY_MIN

```ARRAY_MIN(ARRAY) -> type(array element)```

The MIN function returns the minimum value of the expression.

The `Sql` transform with `engine = ZETA` or `INTERNAL` uses the same precision,
null handling and ordering rules as
`ARRAY_MAX`, selecting the minimum element instead.

Example:

ARRAY_MIN(I)

### ASIN

```ASIN(numeric) -> DOUBLE```

Calculate the arc sine. See also Java Math.asin.

Example:

ASIN(D)

### ATAN

```ATAN(numeric) -> DOUBLE```

Calculate the arc tangent. See also Java Math.atan.

Example:

ATAN(D)

### ATAN2

```ATAN2(numeric, numeric) -> DOUBLE```

Calculate the arc tangent of the quotient of the two arguments. See also Java Math.atan2.

Example:

ATAN2(Y, X)

### COS

```COS(numeric) -> DOUBLE```

Calculate the trigonometric cosine. See also Java Math.cos.

Example:

COS(ANGLE)

### COSH

```COSH(numeric) -> DOUBLE```

Calculate the hyperbolic cosine. See also Java Math.cosh.

Example:

COSH(X)

### COT

```COT(numeric) -> DOUBLE```

Calculate the trigonometric cotangent (1/TAN(ANGLE)). See also Java Math.* functions.

Example:

COT(ANGLE)

### SIN

```SIN(numeric) -> DOUBLE```

Calculate the trigonometric sine. See also Java Math.sin.

Example:

SIN(ANGLE)

### SINH

```SINH(numeric) -> DOUBLE```

Calculate the hyperbolic sine. See also Java Math.sinh.

Example:

SINH(ANGLE)

### TAN

```TAN(numeric) -> DOUBLE```

Calculate the trigonometric tangent. See also Java Math.tan.

Example:

TAN(ANGLE)

### TANH

```TANH(numeric) -> DOUBLE```

Calculate the hyperbolic tangent. See also Java Math.tanh.

Example:

TANH(X)

### MOD

```MOD(dividendNumeric, divisorNumeric ) -> type(divisorNumeric)```

The modulus expression.

Result is NULL if either of arguments is NULL. If divisor is 0, an exception is raised. Result has the same sign as dividend or is equal to 0.

Usually arguments should have scale 0, but it isn't required by H2.

Example:

MOD(A, B)

### CEIL / CEILING

```CEIL | CEILING (numeric) -> NUMERIC (same type, scale 0)```

Returns the smallest integer value that is greater than or equal to the argument. This method returns value of the same type as argument, but with scale set to 0 and adjusted precision, if applicable.

Example:

CEIL(A)

### EXP

```EXP(numeric) -> DOUBLE```

See also Java Math.exp.

Example:

EXP(A)

### FLOOR

```FLOOR(numeric) -> NUMERIC (same type, scale 0)```

Returns the largest integer value that is less than or equal to the argument. This method returns value of the same type as argument, but with scale set to 0 and adjusted precision, if applicable.

Example:

FLOOR(A)

### LN

```LN(numeric) -> DOUBLE```

Calculates the natural (base e) logarithm. Argument must be a positive numeric value.

Example:

LN(A)

### LOG

```LOG(baseNumeric, numeric) -> DOUBLE```

Calculates the logarithm with the specified base. Both arguments must be positive numeric values and the base cannot be 1. `LOG` requires exactly two arguments; use `LN` for the natural logarithm and `LOG10` for base 10.

Example:

LOG(2, A)

### LOG10

```LOG10(numeric) -> DOUBLE```

Calculates the base 10 logarithm. Argument must be a positive numeric value.

Example:

LOG10(A)

### RADIANS

```RADIANS(numeric) -> DOUBLE```

See also Java Math.toRadians.

Example:

RADIANS(A)

### SQRT

```SQRT(numeric) -> DOUBLE```

See also Java Math.sqrt.

Example:

SQRT(A)

### PI

```PI() -> DOUBLE```

See also Java Math.PI.

Example:

PI()

### POWER

```POWER(numeric, numeric) -> DOUBLE```

See also Java Math.pow.

Example:

POWER(A, B)

### RAND / RANDOM

```RAND | RANDOM([ int ]) -> DOUBLE```

Returns a pseudo random double between 0 (including) and 1 (excluding). Each call uses a new generator; when an argument is provided it is used as the seed for that call, so the result is deterministic for the same seed.

Example:

RAND()

### ROUND

```ROUND(numeric[, digitsInt]) -> NUMERIC (same type)```

Rounds to a number of fractional digits. This method returns value of the same type as argument, but with adjusted precision and scale, if applicable.

Note that when `digitsInt` is negative and the argument is an integral type, the rounded value can fall outside the range of that type. For example, ROUND(2147483647, -1) should be 2147483650, but this value is not allowed for the INT data type. It leads to an exception. To avoid it cast argument of this function to a higher data type. CEIL and FLOOR overflow the same way; TRUNC rounds toward zero and therefore cannot.

Example:

ROUND(N, 2)

### SIGN

```SIGN(numeric) -> INT```

Returns -1 if the value is smaller than 0, 0 if zero or NaN, and otherwise 1.

Example:

SIGN(N)

### TRUNC

```TRUNC | TRUNCATE(numeric[, digitsInt]) -> NUMERIC (same type)```

When a numeric argument is specified, truncates it to a number of digits (to the next value closer to 0) and returns value of the same type as argument, but with adjusted precision and scale, if applicable.

Example:

TRUNC(N, 2)

### TRIM_SCALE

```TRIM_SCALE(numeric) -> NUMERIC (same type)```

Reduce the scale of a number by removing trailing zeroes. The scale is adjusted accordingly.

Example:

TRIM_SCALE(N)

## Time and Date Functions

### CURRENT_DATE

```CURRENT_DATE [()] -> DATE```

Returns the current date.

These functions return the same value within a transaction (default) or within a command depending on database mode.

Example:

CURRENT_DATE

### CURRENT_TIME

```CURRENT_TIME [()] -> TIME```

Returns the current time with system time zone. The actual maximum available precision depends on operating system and JVM and can be 3 (milliseconds) or higher. Higher precision is not available before Java 9.

Example:

CURRENT_TIME

### CURRENT_TIMESTAMP / NOW

```CURRENT_TIMESTAMP[()] | NOW() -> TIMESTAMP```

Returns the current timestamp with system time zone. The actual maximum available precision depends on operating system and JVM and can be 3 (milliseconds) or higher. Higher precision is not available before Java 9.

Example:

CURRENT_TIMESTAMP

### DATEADD / TIMESTAMPADD

```DATEADD | TIMESTAMPADD(dateAndTime, addIntLong, datetimeFieldString) -> type(dateAndTime)```

Adds units to a date-time value. The datetimeFieldString indicates the unit. Use negative values to subtract units. addIntLong may be a long value when manipulating milliseconds, microseconds, or nanoseconds otherwise its range is restricted to int. This method returns a value with the same type as specified value if unit is compatible with this value. If specified field is a HOUR, MINUTE, SECOND, MILLISECOND, etc and value is a DATE value DATEADD returns combined TIMESTAMP. Fields DAY, MONTH, YEAR, WEEK, etc are not allowed for TIME values.

Example:

DATEADD(CREATED, 1, 'MONTH')

### DATEDIFF

```DATEDIFF(aDateAndTime, bDateAndTime, datetimeFieldString) -> LONG```

Returns the number of crossed unit boundaries between two date-time values. The datetimeField indicates the unit.

Example:

DATEDIFF(T1.CREATED, T2.CREATED, 'MONTH')

### DATE_TRUNC

```DATE_TRUNC(dateAndTime, datetimeFieldString) -> dateAndTime (same type)```

Truncates the specified date-time value to the specified field.

Example:

DATE_TRUNC(CREATED, 'DAY')

### DAYNAME

```DAYNAME(dateAndTime) -> STRING```

Returns the name of the day (in English).

Example:

DAYNAME(CREATED)

### DAY_OF_MONTH

```DAY_OF_MONTH(dateAndTime) -> INT```

Returns the day of the month (1-31).

Example:

DAY_OF_MONTH(CREATED)

### DAY_OF_WEEK

```DAY_OF_WEEK(dateAndTime) -> INT```

Returns the day of the week (1-7) (Monday-Sunday). The result is always ISO-based (Monday is 1, Sunday is 7) and does not depend on the system locale.

Example:

DAY_OF_WEEK(CREATED)

### DAY_OF_YEAR

```DAY_OF_YEAR(dateAndTime) -> INT```

Returns the day of the year (1-366).

Example:

DAY_OF_YEAR(CREATED)

### EXTRACT

```EXTRACT(datetimeField FROM dateAndTime) -> INT```

Returns a value of the specific time unit from a date/time value. Every field, including EPOCH, is returned as an `INT`. Note that EPOCH seconds are truncated to a 32-bit integer, so timestamps after 2038-01-19 (UTC) overflow.

The following are valid field names for EXTRACT:

- `CENTURY`: The century; for interval values, the year field divided by 100
- `DAY`: The day of the month (1-31); for interval values, the number of days
- `DECADE`: The year field divided by 10
- `DOW` or `DAYOFWEEK`: The day of the week as Sunday (0) to Saturday (6)
- `DOY`: The day of the year (1-365/366)
- `EPOCH`: For timestamp values, the number of seconds since 1970-01-01 00:00:00; for interval values, the total number of seconds
- `HOUR`: The hour field (0-23)
- `ISODOW`: The day of the week as Monday (1) to Sunday (7), matching ISO 8601
- `ISOYEAR`: The ISO 8601 week-numbering year
- `MICROSECONDS`: The microseconds field within the current second (0-999999); whole seconds are not included
- `MILLENNIUM`: The millennium; for interval values, the year field divided by 1000
- `MILLISECOND`: The milliseconds field within the current second (0-999); whole seconds are not included
- `MINUTE`: The minutes field (0-59)
- `MONTH`: The number of the month within the year (1-12); for interval values, the number of months modulo 12 (0-11)
- `QUARTER`: The quarter of the year (1-4) that the date is in
- `SECOND`: The seconds field, including any fractional seconds
- `WEEK`: The week-of-year using the ISO week definition (weeks start on Monday and week 1 is the first week with at least 4 days in the new year, so it can start in the previous December); the days in early January that belong to the last ISO week of the previous year return 0 (0-53)
- `YEAR`: The year field

The EXTRACT function supports all four DateTime literal types:

- `DATE`: For extracting date components from a date literal
 ```sql
 EXTRACT(YEAR FROM DATE '2025-05-21')
 ```

- `TIME`: For extracting time components from a time literal
 ```sql
 EXTRACT(HOUR FROM TIME '17:57:40')
 ```

- `TIMESTAMP`: For extracting date and time components from a timestamp literal
 ```sql
 EXTRACT(YEAR FROM TIMESTAMP '2025-05-21T17:57:40')
 ```

- `TIMESTAMP WITH TIMEZONE`: For extracting components from a timestamp with timezone literal
 ```sql
 EXTRACT(HOUR FROM TIMESTAMPTZ '2025-05-21T17:57:40+08:00')
 ```

Examples:

```sql
EXTRACT(YEAR FROM TIMESTAMP '2001-02-16 20:38:40')
EXTRACT(HOUR FROM TIMESTAMP '2001-02-16 20:38:40')
EXTRACT(DOW FROM TIMESTAMP '2001-02-16 20:38:40')
EXTRACT(YEAR FROM eventTime)
EXTRACT(HOUR FROM eventTime)
EXTRACT(DOW FROM eventTime)
```

### FORMATDATETIME

```FORMATDATETIME(dateAndTime, formatString) -> STRING```

Formats a date, time or timestamp as a string. The most important format characters are: y year, M month, d day, H hour, m minute, s second. For details of the format, see java.time.format.DateTimeFormatter.

Month, weekday, era, quarter and am/pm names are always rendered in English, so the result does not depend on the default locale of the worker that runs the transform. `FORMATDATETIME(dt, 'EEEE')` therefore agrees with `DAYNAME(dt)`, and `FORMATDATETIME(dt, 'MMMM')` with `MONTHNAME(dt)`.

The same fixed locale also decides the week rules, so the localized fields `Y` (week based year), `w`, `W` and the numeric weekday `e` and `c` are resolved with the week starting on Sunday and one day being enough to make the first week, on every worker. Use `y`, `M`, `d` and the day of year `D` for values that must not depend on week rules at all.

Example:

CALL FORMATDATETIME(CREATED, 'yyyy-MM-dd HH:mm:ss')

### HOUR

```HOUR(dateAndTime) -> INT```

Returns the hour (0-23) from a date/time value.

Example:

HOUR(CREATED)

### MINUTE

```MINUTE(dateAndTime) -> INT```

Returns the minute (0-59) from a date/time value.

This function is deprecated, use EXTRACT instead of it.

Example:

MINUTE(CREATED)

### MONTH

```MONTH(dateAndTime) -> INT```

Returns the month (1-12) from a date/time value.

This function is deprecated, use EXTRACT instead of it.

Example:

MONTH(CREATED)

### MONTHNAME

```MONTHNAME(dateAndTime) -> STRING```

Returns the name of the month (in English).

Example:

MONTHNAME(CREATED)

### IS_DATE

```IS_DATE(string, formatString) -> BOOLEAN```
Validates whether a string can be parsed as a date/time value using the specified format pattern.

**Supported Format Patterns:**

DateTime Formats:
- `yyyy-MM-dd HH:mm:ss` - Standard datetime format
- `yyyy-MM-dd HH:mm:ss.SSS` - Datetime with milliseconds
- `yyyy-MM-dd'T'HH:mm:ss` - ISO 8601 datetime format
- `yyyy-MM-dd'T'HH:mm:ss.SSS` - ISO 8601 datetime with milliseconds
- `yyyy/MM/dd HH:mm:ss` - Datetime with slash separator
- `yyyy/MM/dd HH:mm:ss.SSS` - Datetime with slash separator and milliseconds
- `yyyyMMddHHmmss` - Compact datetime format

Date Formats:
- `yyyy-MM-dd` - ISO 8601 date format
- `yyyy/MM/dd` - Date with slash separator
- `yyyyMMdd` - Compact date format

Time Formats:
- `HH:mm:ss` - Standard time format
- `HH:mm:ss.SSS` - Time with milliseconds
- `HHmmss` - Compact time format

Example:

```sql
CALL IS_DATE('2021-04-08 13:34:45', 'yyyy-MM-dd HH:mm:ss')
-- Returns true

CALL IS_DATE('2021/04/08', 'yyyy/MM/dd')
-- Returns true

CALL IS_DATE('20210408', 'yyyyMMdd')
-- Returns true

-- Consistent with TO_DATE
SELECT CASE
  WHEN IS_DATE(date_string, 'yyyy-MM-dd HH:mm:ss')
  THEN TO_DATE(date_string, 'yyyy-MM-dd HH:mm:ss')
  ELSE NULL
END as parsed_date
```

### PARSEDATETIME / TO_DATE

```PARSEDATETIME | TO_DATE(string, formatString) -> TIMESTAMP | DATE | TIME```
Parses a string into a date/time value using the specified format pattern.

**Supported Format Patterns:**

DateTime Formats (returns TIMESTAMP):
- `yyyy-MM-dd HH:mm:ss` - Standard datetime format
- `yyyy-MM-dd HH:mm:ss.SSS` - Datetime with milliseconds
- `yyyy-MM-dd'T'HH:mm:ss` - ISO 8601 datetime format
- `yyyy-MM-dd'T'HH:mm:ss.SSS` - ISO 8601 datetime with milliseconds
- `yyyy/MM/dd HH:mm:ss` - Datetime with slash separator
- `yyyy/MM/dd HH:mm:ss.SSS` - Datetime with slash separator and milliseconds
- `yyyyMMddHHmmss` - Compact datetime format

Date Formats (returns DATE):
- `yyyy-MM-dd` - ISO 8601 date format
- `yyyy/MM/dd` - Date with slash separator
- `yyyyMMdd` - Compact date format

Time Formats (returns TIME):
- `HH:mm:ss` - Standard time format
- `HH:mm:ss.SSS` - Time with milliseconds
- `HHmmss` - Compact time format

**Note:** When using single quotes (`'`) in format patterns (e.g., for ISO 8601 'T' separator), they must be escaped as `''` in SQL.

Examples:

```sql
-- DateTime examples
CALL PARSEDATETIME('2021-04-08 13:34:45', 'yyyy-MM-dd HH:mm:ss')
CALL TO_DATE('2021-04-08T13:34:45', 'yyyy-MM-dd''T''HH:mm:ss')
CALL PARSEDATETIME('2024-06-15 14:30:45.123', 'yyyy-MM-dd HH:mm:ss.SSS')
CALL PARSEDATETIME('2021/04/08 13:34:45', 'yyyy/MM/dd HH:mm:ss')
CALL PARSEDATETIME('20210408133445', 'yyyyMMddHHmmss')

-- Date examples
CALL TO_DATE('2021-04-08', 'yyyy-MM-dd')
CALL TO_DATE('2021/04/08', 'yyyy/MM/dd')
CALL TO_DATE('20210408', 'yyyyMMdd')

-- Time examples
CALL PARSEDATETIME('14:30:45', 'HH:mm:ss')
CALL PARSEDATETIME('14:30:45.123', 'HH:mm:ss.SSS')
CALL PARSEDATETIME('143045', 'HHmmss')
```

### QUARTER

```QUARTER(dateAndTime) -> INT```

Returns the quarter (1-4) from a date/time value.

Example:

QUARTER(CREATED)

### SECOND

```SECOND(dateAndTime) -> INT```

Returns the second (0-59) from a date/time value.

This function is deprecated, use EXTRACT instead of it.

Example:

SECOND(CREATED)

### WEEK

```WEEK(dateAndTime) -> INT```

Returns the week-of-year (0-53) from a date/time value.

The calculation uses the ISO week definition (a week starts on Monday and week 1 is the first week with at least 4 days in the new year, so it can start in the previous December), so the days in early January that belong to the last ISO week of the previous year return 0. For example, 2020-01-01 returns 1 because its week already has four days in 2020, while 2021-01-01 returns 0 because its week belongs to 2020. The result does not depend on the system locale.

Example:

WEEK(CREATED)

### YEAR

```YEAR(dateAndTime) -> INT```

Returns the year from a date/time value.

Example:

YEAR(CREATED)

### FROM_UNIXTIME

```FROM_UNIXTIME(unixtime, formatString, timeZone) -> STRING```

Convert the number of seconds from the UNIX epoch (1970-01-01 00:00:00 UTC) to a string representing the timestamp of that moment.

The most important format characters are: y year, M month, d day, H hour, m minute, s second. For details of the format, see `java.time.format.DateTimeFormatter`.

Text pattern letters (such as `MMM`, `EEE`) are interpreted in English, independent of the worker JVM locale.

`timeZone` is optional, default value is system's time zone. `timezone` value can be a `UTC+ timezone offset`, for example, `UTC+8` represents the Asia/Shanghai time zone, see  https://en.wikipedia.org/wiki/List_of_tz_database_time_zones .

As in `FORMATDATETIME`, the localized week fields `Y`, `w`, `W`, `e` and `c` follow the fixed English week rules.


Example:

// use default zone

CALL FROM_UNIXTIME(1672502400, 'yyyy-MM-dd HH:mm:ss')

or

// use given zone

CALL FROM_UNIXTIME(1672502400, 'yyyy-MM-dd HH:mm:ss','UTC+6')

### UNIX_TIMESTAMP

```UNIX_TIMESTAMP() | UNIX_TIMESTAMP(string[, pattern]) | UNIX_TIMESTAMP(dateTime) -> BIGINT```

Convert a datetime to the number of seconds since the UNIX epoch (1970-01-01 00:00:00 UTC). The inverse of `FROM_UNIXTIME`.

- No argument: current epoch seconds.
- String argument: parsed with the given `pattern` (default `yyyy-MM-dd HH:mm:ss`). For pattern characters see `java.time.format.DateTimeFormatter`.
- `dateTime` argument: a TIMESTAMP / TIMESTAMP WITH TIME ZONE / DATE column.

`dateTime` and string inputs are resolved against the system's time zone; a TIMESTAMP WITH TIME ZONE value uses its own offset. A string whose pattern carries a zone offset (for example `yyyy-MM-dd HH:mm:ssXXX`) uses that offset rather than the system time zone. Unparseable string input returns NULL rather than raising an error. An explicit NULL pattern or an invalid pattern string returns NULL for all input types. The `pattern` argument is only consulted for string input; it is ignored for typed datetime arguments. A pattern without a full date (for example `HH:mm:ss` or `yyyy-MM`) causes every row to return NULL, because the parser requires at least a date component. Numeric input is not supported and returns NULL; other non-temporal types (for example TIME, BOOLEAN, BYTES) raise an error. An out-of-range day-of-month (for example `2023-02-30`) is adjusted to the last valid day of that month, consistent with the other date-time functions. Unlike `FROM_UNIXTIME`, `UNIX_TIMESTAMP` does not accept a time zone argument. To convert a datetime in a specific time zone, use `AT TIME ZONE` to obtain a TIMESTAMP_TZ value first. If a user-defined function (UDF) with the same name exists, it is shadowed by this built-in. Text pattern letters (such as `MMM`, `EEE`) are interpreted in English, independent of the worker JVM locale.

Example:

select UNIX_TIMESTAMP('2023-01-01 00:00:00') as ts

select UNIX_TIMESTAMP('2023/01/01 00:00:00', 'yyyy/MM/dd HH:mm:ss') as ts

select UNIX_TIMESTAMP(dt) as ts

-- convert a TIMESTAMP in a non-default time zone
select UNIX_TIMESTAMP(dt AT TIME ZONE 'UTC+8') as ts

### AT TIME ZONE

```dateAndTime AT TIME ZONE 'timeZone' -> TIMESTAMP_TZ```

Convert a timestamp value to a TIMESTAMP WITH TIME ZONE value in the specified time zone.

`timeZone` value can be a `UTC+ timezone offset`, for example, `+08:00` represents the Asia/Shanghai time zone, see https://en.wikipedia.org/wiki/List_of_tz_database_time_zones .

Example:

local_date_time AT TIME ZONE '+09:00'

offset_date_time AT TIME ZONE 'Pacific/Honolulu'

## Crypto Functions

### AES_ENCRYPT

```AES_ENCRYPT(value, key[, iv]) -> STRING```

Encrypts `value` with AES/CBC/PKCS5Padding and returns a Base64-encoded ciphertext. Returns **NULL** if `value` is **NULL**.

- `value`: the plaintext to encrypt. Any non-null scalar value is converted to a string; array and map inputs are rejected.
- `key`: the secret key. If it starts with `base64:`, the remainder is decoded as a raw AES key and must be 16, 24, or 32 bytes (AES-128/192/256); only this `base64:` form is wire-compatible with the `AesCbcEncryptor` used by the `FieldEncryptTransform`. Any other value is treated as a passphrase: it is hashed once with SHA-256 and the first 16 bytes are used as an AES-128 key, so arbitrary-length passphrases are supported. Passphrase mode is an unsalted fast KDF; for strong protection use a random `base64:` key and treat it as a secret. A `base64:` key and a passphrase are not interchangeable.
- `iv`: optional initialization vector. If provided, its UTF-8 bytes are used as the IV and must be exactly 16 bytes; the returned ciphertext contains only the encrypted bytes and the caller is responsible for storing the IV. If omitted, a random 16-byte IV is generated per call and prepended to the ciphertext, so `AES_DECRYPT` can recover it without an explicit IV. An explicit `NULL` IV is rejected (omit the argument instead).

Example:

AES_ENCRYPT(name, 'mySecretPass')

AES_ENCRYPT(name, 'mySecretPass', '1234567890123456')

AES_ENCRYPT(name, 'base64:MTIzNDU2Nzg5MDEyMzQ1Ng==')

SELECT AES_DECRYPT(AES_ENCRYPT(name, 'mySecretPass'), 'mySecretPass') AS name_enc FROM dual

NOTE:
- CBC is an unauthenticated mode: a wrong key or a corrupted ciphertext may (about once in 256) decrypt to garbage instead of throwing. Do not rely on a decryption error to detect a wrong key.
- When `iv` is omitted the ciphertext is non-deterministic (a fresh random IV is generated for each call). To get a deterministic ciphertext, provide an explicit `iv`.

### AES_DECRYPT

```AES_DECRYPT(value, key[, iv]) -> STRING```

Decrypts a Base64 AES/CBC/PKCS5Padding ciphertext. Returns **NULL** if `value` is **NULL**.

- `value`: the Base64-encoded ciphertext produced by `AES_ENCRYPT`.
- `key`: the secret key, with the same conventions as `AES_ENCRYPT`. It must match the key used for encryption.
- `iv`: optional initialization vector. When omitted, the first 16 bytes of the decoded payload are treated as the IV (the format produced by `AES_ENCRYPT` without an IV). When provided, its UTF-8 bytes are used as the IV (must be 16 bytes) and the whole decoded payload is treated as the ciphertext. An explicit `NULL` IV is rejected.

Example:

AES_DECRYPT(cipher, 'mySecretPass')

AES_DECRYPT(AES_ENCRYPT(name, 'mySecretPass'), 'mySecretPass')

AES_DECRYPT(cipher, 'mySecretPass', '1234567890123456')

### SM4_ENCRYPT

```SM4_ENCRYPT(value, key[, iv]) -> BINARY```

Encrypts `value` with SM4/CBC/PKCS5Padding and returns raw ciphertext bytes (BINARY). Returns **NULL** if `value` is **NULL**. Available in both the Zeta and Calcite SQL transforms.

The result is raw bytes, intentionally different from the Base64 string envelope of `AES_ENCRYPT`/`AES_DECRYPT`: the output is byte-for-byte interchangeable with any conforming external SM4/CBC implementation. Use `TO_BASE64` on the result only for display or storage, and decode it back to raw bytes before calling `SM4_DECRYPT`.

- `value`: the plaintext to encrypt. Any non-null scalar value is converted to a string; array and map inputs are rejected.
- `key`: the secret key. If it starts with `base64:`, the remainder is decoded as a raw SM4 key and must be exactly 16 bytes (SM4 is 128-bit only; there are no 192/256 variants). Any other value is treated as a passphrase: it is hashed once with SHA-256 and the first 16 bytes are used, so arbitrary-length passphrases are supported. Passphrase mode is an unsalted fast KDF; for strong protection use a random `base64:` key and treat it as a secret. A `base64:` key and a passphrase are not interchangeable.
- `iv`: optional initialization vector. If provided, its UTF-8 bytes are used as the IV and must be exactly 16 bytes; the returned value contains only the encrypted bytes and the caller is responsible for storing the IV. If omitted, a random 16-byte IV is generated per call and prepended to the ciphertext, so `SM4_DECRYPT` can recover it without an explicit IV. An explicit `NULL` IV is rejected (omit the argument instead).

Example:

SM4_ENCRYPT(name, 'mySecretPass')

SM4_ENCRYPT(name, 'mySecretPass', '1234567890123456')

SM4_ENCRYPT(name, 'base64:MTIzNDU2Nzg5MDEyMzQ1Ng==')

SELECT SM4_DECRYPT(SM4_ENCRYPT(name, 'mySecretPass'), 'mySecretPass') AS name_dec FROM dual

NOTE:
- CBC is an unauthenticated mode: a wrong key or a corrupted ciphertext may (about once in 256) decrypt to garbage instead of throwing. Do not rely on a decryption error to detect a wrong key.
- When `iv` is omitted the ciphertext is non-deterministic (a fresh random IV is generated for each call). To get a deterministic ciphertext, provide an explicit `iv`.

### SM4_DECRYPT

```SM4_DECRYPT(ciphertext, key[, iv]) -> STRING```

Decrypts raw SM4/CBC/PKCS5Padding ciphertext bytes (BINARY) and returns the UTF-8 plaintext. Returns **NULL** if `ciphertext` is **NULL**. Available in both the Zeta and Calcite SQL transforms.

- `ciphertext`: the raw ciphertext bytes produced by `SM4_ENCRYPT`. A Base64 string is not accepted: `TO_BASE64` is display-only storage, decode it back to raw bytes before calling `SM4_DECRYPT`.
- `key`: the secret key, with the same conventions as `SM4_ENCRYPT`. It must match the key used for encryption.
- `iv`: optional initialization vector. When omitted, the first 16 bytes of the ciphertext are treated as the IV (the format produced by `SM4_ENCRYPT` without an IV). When provided, its UTF-8 bytes are used as the IV (must be 16 bytes) and the whole payload is treated as the ciphertext. An explicit `NULL` IV is rejected.

Example:

SM4_DECRYPT(cipher, 'mySecretPass')

SM4_DECRYPT(SM4_ENCRYPT(name, 'mySecretPass'), 'mySecretPass')

SM4_DECRYPT(cipher, 'mySecretPass', '1234567890123456')

## JSON Functions

### GET_JSON_OBJECT

```GET_JSON_OBJECT(json, path) -> STRING```

Extracts a value from a JSON string using a JSON path and returns it as a string. Available in both the Zeta and Calcite SQL transforms.

Supported path syntax:

- `$` — the root document
- `.field` — object field access
- `[n]` — array index (non-negative integer)
- `['field']` / `["field"]` — bracket field access (for keys containing `.` or `[`)

Wildcards (`[*]`, `.*`), recursive descent (`..`) and filter expressions (`[?(...)]`) are not supported.

Return semantics:

- Any null input (`json` or `path`) → `null`
- Invalid JSON → `null`
- Path does not match / array index out of bounds → `null`
- A JSON `null` value → `null`
- A string value → the unquoted string content
- A number or boolean → the value rendered as text
- An object or array → the raw (compact) JSON text of that node

Example:

GET_JSON_OBJECT('{"a":"hello","b":[10,20]}', '$.a')

GET_JSON_OBJECT('{"a":{"b":1}}', '$.a')

GET_JSON_OBJECT('{"b":[10,20]}', '$.b[1]')

SELECT CASE WHEN GET_JSON_OBJECT(name, '$.key1') = 'value1' THEN 'A' ELSE 'B' END AS r FROM dual

## System Functions

### CAST

```CAST(value as dataType) -> dataType```

Converts a value to another data type.

Supported data types: STRING | VARCHAR, TINYINT, SMALLINT, INT | INTEGER, LONG | BIGINT, BYTE, FLOAT, DOUBLE, DECIMAL(p,s), TIMESTAMP | DATETIME, TIMESTAMP_TZ, DATE, TIME, BYTES | BINARY, BOOLEAN

Example:
* CAST(NAME AS INT)
* CAST(FLAG AS BOOLEAN)

NOTE:
Converts a value to a BOOLEAN data type according to the following rules:
1. If the value can be interpreted as a boolean string (`'true'` or `'false'`), it returns the corresponding boolean value.
2. If the value can be interpreted as a numeric value (`1` or `0`), it returns `true` for `1` and `false` for `0`.
3. If the value cannot be interpreted according to the above rules, it throws a `TransformException`.

NOTE:
Casting to `INT` | `INTEGER` throws a `TransformException` when the source value is outside the
target's range, for example `CAST(3000000000 AS INT)`. `TINYINT` and `SMALLINT` behave the same way
for a string source, such as `CAST('300' AS TINYINT)`. Use `TRY_CAST` to get `NULL` instead of an
error.

A narrowing or floating-point source is rejected earlier, while the statement is prepared rather
than while a row is read: `CAST(double_col AS INT)` and `CAST(bigint_col AS TINYINT)` both fail with
`Unsupported CAST FROM ... AS type: ...`, and `TRY_CAST` does not turn those into `NULL`. A
fractional value reaches an integral target only through `COALESCE` or `IFNULL`, where the target
type is inferred rather than written, and there it is truncated towards zero: when `int_col` is
`NULL`, `COALESCE(int_col, double_col)` on `5.7` gives `5`.

`BIGINT` | `LONG` is range-checked the same way, but only an overflowing string source reaches it as
a cast, such as `CAST('9223372036854775808' AS BIGINT)`, where `TRY_CAST` returns `NULL`. A `DECIMAL`
or `DOUBLE` source is refused while the statement is prepared, so it reaches `BIGINT` only through
`COALESCE` or `IFNULL`: when `bigint_col` is `NULL`, `COALESCE(bigint_col, decimal_col)` on
`18446744073709551616` now fails instead of returning `0`. `TRY_CAST` cannot turn that into `NULL`,
because no cast is involved.

### TRY_CAST

```TRY_CAST(value as dataType) -> dataType | NULL```

This function is similar to CAST, but when the conversion fails, it returns NULL instead of throwing an exception.

Supported data types: STRING | VARCHAR, TINYINT, SMALLINT, INT | INTEGER, LONG | BIGINT, BYTE, FLOAT, DOUBLE, DECIMAL(p,s), TIMESTAMP | DATETIME, TIMESTAMP_TZ, DATE, TIME, BYTES | BINARY, BOOLEAN

Example:

TRY_CAST(NAME AS INT)

### COALESCE

```COALESCE(aValue, bValue [,...]) -> type(of first non-null arg)```

Returns the first value that is not null. If subsequent arguments have different data types from the first argument, they will be automatically converted to the type of the first argument.

Because the target type comes from the first argument rather than the widest, a later argument is narrowed to it, so an out-of-range value now fails instead of wrapping. To keep the widest type, write the cast yourself: `COALESCE(CAST(int_col AS BIGINT), bigint_col)`. A `DECIMAL` or `DOUBLE` argument cannot be cast to `BIGINT` at all, so for those put the wider argument first instead, as in `COALESCE(decimal_col, bigint_col)`. Reordering is not a drop-in change though: it also changes which argument wins when both are non-null.

Example:

COALESCE(A, B, C)

Example with type conversion:

```
-- If A is a string field and B is an integer field
-- B will be converted to string when A is null
SELECT COALESCE(A, B) as result FROM my_table
```

### IFNULL

```IFNULL(aValue, bValue) -> type(of first non-null arg)```

Returns the first value that is not null. If subsequent arguments have different data types from the first argument, they will be automatically converted to the type of the first argument.

Because the target type comes from the first argument rather than the widest, a later argument is narrowed to it, so an out-of-range value now fails instead of wrapping. To keep the widest type, write the cast yourself: `IFNULL(CAST(int_col AS BIGINT), bigint_col)`. A `DECIMAL` or `DOUBLE` argument cannot be cast to `BIGINT` at all, so for those put the wider argument first instead, as in `IFNULL(decimal_col, bigint_col)`. Reordering is not a drop-in change though: it also changes which argument wins when both are non-null.

Example:

IFNULL(A, B)

### NULLIF

```NULLIF(aValue, bValue) -> type(aValue) | NULL```

Returns NULL if 'a' is equal to 'b', otherwise 'a'.

Example:

NULLIF(A, B)


### IF
```IF(condition, trueValue, falseValue) -> type(of values)```

Returns `trueValue` if the condition is true, otherwise `falseValue`. A null condition is treated as false, so a null condition returns `falseValue`. A non-boolean condition is an error. Only the selected branch is evaluated.

The two value branches may have different types: the result type is their common type. When one branch is a string, the result is a string and the other branch value is converted following CAST semantics; otherwise the wider numeric type is used. A `NULL` branch keeps the other branch's type.

Example:

IF(A > 1, 'A', 'B')

### MULTI_IF
```MULTI_IF(condition1, value1, condition2, value2,... conditionN, valueN, bValue) -> type(of values)```

returns the first value for which the corresponding condition is true. If all conditions are false, it returns the last value.

Example:

MULTI_IF(A > 1, 'A', B > 1, 'B', C > 1, 'C', 'D')

### CASE WHEN
```CASE WHEN <condition> THEN <expr> [WHEN...] [ELSE <expr>] END -> type(of result expressions)```
Returns different values based on conditions.

```
select
  case
    when c_string in ('c_string') then 1
    else 0
  end as c_string_1,
  case
    when c_string not in ('c_string') then 1
    else 0
  end as c_string_0,
  case
    when c_tinyint = 117
    and TO_CHAR(c_boolean) = 'true' then 1
    else 0
  end as c_tinyint_boolean_1,
  case
    when c_tinyint != 117
    and TO_CHAR(c_boolean) = 'true' then 1
    else 0
  end as c_tinyint_boolean_0,
  case
    when c_tinyint != 117
    or TO_CHAR(c_boolean) = 'true' then 1
    else 0
  end as c_tinyint_boolean_or_1,
  case
    when c_int > 1
    and c_bigint > 1
    and c_float > 1
    and c_double > 1
    and c_decimal > 1 then 1
    else 0
  end as c_number_1,
  case
    when c_tinyint <> 117 then 1
    else 0
  end as c_number_0,
  case
    when c_boolean then 1
    else 0
  end as c_boolean_0
from
  dual
```

It is used to determine whether the condition is valid and return different values according to different judgments

Example:

case when c_string in ('c_string') then 1 else 0 end

case when c_string in ('c_string') then true else false end

### UUID

```UUID() -> STRING```

Generate a uuid through java function.

Example:

select UUID() as seatunnel_uuid

### ARRAY

```ARRAY<T> array(T, ...) -> ARRAY<T>```
Create an array consisting of variadic elements and return it. Here, T can be either “column” or “literal”.

Example:

select ARRAY(1,2,3) as arrays
select ARRAY('c_1',2,3.12) as arrays
select ARRAY(column1,column2,column3) as arrays

notes: Element types are unified following the numeric/string promotion rules, so string, tinyint, smallint, int, bigint, float and double elements are supported. See the [Collection expressions](sql.md) section for details.

### MAP

```MAP<V> map(key1, value1, key2, value2, ...) -> MAP<K, V>```

Create a map from alternating key/value arguments. The number of arguments must be even and keys cannot be NULL. Keys are converted to strings at runtime, but the declared key type of the result follows the key expressions' types, so prefer string key expressions; the declared value type follows the value expressions.

Example:

select MAP('a', 1, 'b', 2) as maps
select MAP('k1', column1, 'k2', column2) as maps

### LATERAL VIEW
#### EXPLODE
```EXPLODE(array of T) -> rows(value: T)``` 
```OUTER EXPLODE(array of T) -> rows(value: T | NULL)```

Used to flatten array columns into multiple rows. It applies the EXPLODE function to an array and generates a new row for each element.

EXPLODE: Converts an array column into multiple rows. No rows generated if array is NULL or empty.

OUTER EXPLODE: Returns NULL when array is NULL or empty, ensuring at least one row is generated.

EXPLODE(SPLIT(field_name, separator)): Splits a string into an array using the specified separator, then explodes it into rows.

EXPLODE(ARRAY(value1, value2, ...)): Explodes a custom-defined array into multiple rows.

Example:
```
SELECT * FROM dual
	LATERAL VIEW EXPLODE ( SPLIT ( NAME, ',' ) ) AS NAME
	LATERAL VIEW EXPLODE ( SPLIT ( pk_id, ';' ) ) AS pk_id
	LATERAL VIEW OUTER EXPLODE ( age ) AS age
	LATERAL VIEW OUTER EXPLODE ( ARRAY(1,1) ) AS num
```

## Vector Functions

`VECTOR_NORM`, `INNER_PRODUCT`, `COSINE_DISTANCE`, `L1_DISTANCE`, `L2_DISTANCE` and
`VECTOR_NORMALIZE` perform intermediate products and differences in double precision
for float vector elements. This avoids float overflow or underflow for finite large
or small elements. `VECTOR_NORMALIZE` still returns float elements; rounding and
underflow in the output representation remain possible. Null inputs and actual zero
vectors retain their handling. No non-finite input validation or sanitization is
added; corrected finite intermediates can also affect results when mixed with
non-finite elements.

Vector functions do not consume or modify their input vector buffers. The same vector field can be used in multiple expressions or as both arguments to a distance function, and remains available to downstream transforms and sinks.

### VECTOR_DIMS

```VECTOR_DIMS(vector) -> INT```

Returns an INT value representing the number of dimensions (elements) in the vector.

Example:

VECTOR_DIMS(vector)

### VECTOR_NORM

```VECTOR_NORM(vector) -> DOUBLE```

Calculates the L2 norm (Euclidean norm) of a vector, which represents the length or magnitude of the vector.

Example:

VECTOR_NORM(vector)

### INNER_PRODUCT

```INNER_PRODUCT(vector1, vector2) -> DOUBLE```

Calculates the inner product (dot product) of two vectors, which is used to measure the similarity and projection between the vectors.

Example:

INNER_PRODUCT(vector1, vector2)

### COSINE_DISTANCE

```COSINE_DISTANCE(vector1, vector2) -> DOUBLE```

Returns a DOUBLE value between 0 and 1:

0: Identical vectors (completely similar)

1: Orthogonal vectors (completely dissimilar)

Example:

COSINE_DISTANCE(vector1, vector2)

### L1_DISTANCE

```L1_DISTANCE(vector1, vector2) -> DOUBLE```

Calculates the Manhattan (L1) distance between two vectors.

Example:

L1_DISTANCE(vector1, vector2)

### L2_DISTANCE

```L2_DISTANCE(vector1, vector2) -> DOUBLE```

Calculates the Euclidean (L2) distance between two vectors.

Example:

L2_DISTANCE(vector1, vector2)

### VECTOR_REDUCE

```VECTOR_REDUCE(vector_field, target_dimension, method)```

Generic vector dimension reduction function that supports multiple reduction methods.

**Parameters:**
- `vector_field`: The vector field to reduce (VECTOR type)
- `target_dimension`: The target dimension (INTEGER, must be smaller than source dimension)
- `method`: The reduction method (STRING):
  - **'TRUNCATE'**: Truncates the vector by keeping only the first N elements. This is the simplest and fastest dimension reduction method, but may lose important information in the truncated dimensions.
  - **'RANDOM_PROJECTION'**: Uses Gaussian random projection with normally distributed random matrix. This method preserves relative distances between vectors while reducing dimensionality, following the Johnson-Lindenstrauss lemma.
  - **'SPARSE_RANDOM_PROJECTION'**: Uses sparse random projection where matrix elements are mostly zero (±√3, 0). This is more computationally efficient than regular random projection while maintaining similar distance preservation properties.

**Returns:** VECTOR type with reduced dimensions

**Example:**
```sql
SELECT id, VECTOR_REDUCE(embedding, 256, 'TRUNCATE') as reduced_embedding FROM table
SELECT id, VECTOR_REDUCE(embedding, 128, 'RANDOM_PROJECTION') as reduced_embedding FROM table
SELECT id, VECTOR_REDUCE(embedding, 64, 'SPARSE_RANDOM_PROJECTION') as reduced_embedding FROM table
```

### VECTOR_NORMALIZE

```VECTOR_NORMALIZE(vector_field)```

Normalizes a vector to unit length (magnitude = 1). This is useful for computing cosine similarity.

**Parameters:**
- `vector_field`: The vector field to normalize (VECTOR type)

**Returns:** VECTOR type - the normalized vector

**Example:**
```sql
SELECT id, VECTOR_NORMALIZE(embedding) as normalized_embedding FROM table
```
