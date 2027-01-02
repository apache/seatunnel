# SQL函数

> SQL函数转换插件功能

## 字符串函数

### ASCII

```ASCII(string) -> INT```

返回字符串中第一个字符的ASCII值。

示例:

ASCII('Hi')

### BIT_LENGTH

```BIT_LENGTH(bytes) -> LONG```

返回二进制字符串中的位数。

示例:

BIT_LENGTH(NAME)

### CHAR_LENGTH / LENGTH

```CHAR_LENGTH | LENGTH (string) -> LONG```

这个方法返回一个字符串中字符的数量。

示例:

CHAR_LENGTH(NAME)

### OCTET_LENGTH

```OCTET_LENGTH(bytes) -> LONG```

返回二进制字符串中字节的数量。

示例:

OCTET_LENGTH(NAME)

### CHAR / CHR

```CHAR | CHR (int) -> STRING```

返回表示ASCII值的字符。

示例:

CHAR(65)

### CONCAT

```CONCAT(string, string[, string ...] ) -> STRING```

组合字符串。与运算符 `||` 不同，**NULL** 参数会被忽略，不会导致结果变为 **NULL**。如果所有参数都是 NULL，则结果是一个空字符串。

示例:

CONCAT(NAME, '_')

### CONCAT_WS

```CONCAT_WS(separatorString, string, string[, string ...] ) -> STRING```

使用分隔符组合字符串。如果分隔符为 **NULL**，则会被视为空字符串。其他 **NULL** 参数会被忽略。剩余的 **非NULL** 参数（如果有）将用指定的分隔符连接起来。如果没有剩余参数，则结果是一个空字符串。

示例:

CONCAT_WS(',', NAME, '_')

### HEXTORAW

```HEXTORAW(string) -> STRING```

将字符串的十六进制表示转换为字符串。每个字符串字符使用4个十六进制字符。

示例:

HEXTORAW(DATA)

### RAWTOHEX

```RAWTOHEX(string | bytes) -> STRING```

将字符串或字节转换为十六进制表示。每个字符串字符使用4个十六进制字符。

示例:

RAWTOHEX(DATA)

### TO_BASE64

```TO_BASE64(value[, charset]) -> STRING```

将字符串或字节编码为 Base64。

默认字符集为 `UTF-8`。可以指定其他字符集。

对于字节输入，不支持 charset 参数，因为该值已经是原始字节。

如果 value 为 **NULL**，返回 **NULL**。

示例:

TO_BASE64(NAME)

TO_BASE64(NAME, 'UTF-16')

TO_BASE64(BINARY_PAYLOAD)

### FROM_BASE64

```FROM_BASE64(value[, charset]) -> STRING```

将 Base64 字符串解码为文本。

默认字符集为 `UTF-8`。可以指定其他字符集。

如果 value 为 **NULL**，返回 **NULL**。

示例:

FROM_BASE64(ENCODED_NAME)

FROM_BASE64(TO_BASE64(NAME, 'UTF-16'), 'UTF-16')

### INSERT

```INSERT(originalString, startInt, lengthInt, addString) -> STRING```

在原始字符串的指定起始位置插入额外的字符串。长度参数指定在原始字符串的起始位置删除的字符数。

示例:

INSERT(NAME, 1, 1, ' ')

### LOWER / LCASE

```LOWER | LCASE (string) -> STRING```

将字符串转换为小写形式。

示例:

LOWER(NAME)

### UPPER / UCASE

```UPPER | UCASE (string) -> STRING```

将字符串转换为大写形式。

示例:

UPPER(NAME)

### LEFT

```LEFT(string, int) -> STRING```

返回最左边的一定数量的字符。

示例:

LEFT(NAME, 3)

### RIGHT

```RIGHT(string, int) -> STRING```

返回最右边的一定数量的字符。

示例:

RIGHT(NAME, 3)

### LOCATE / INSTR / POSITION

```LOCATE(searchString, string[, startInt]) -> INT```

```INSTR(string, searchString[, startInt]) -> INT```

```POSITION(searchString, string) -> INT```

返回字符串中搜索字符串的位置。如果使用了起始位置参数，则忽略它之前的字符。如果位置参数是负数，则返回最右边的位置。如果未找到搜索字符串，则返回 0。请注意，即使参数不区分大小写，此函数也区分大小写。

示例:

LOCATE('.', NAME)

### LPAD

```LPAD(string ,int[, string]) -> STRING```

将字符串左侧填充到指定的长度。如果长度比字符串短，则字符串将在末尾被截断。如果未设置填充字符串，则使用空格填充。

示例:

LPAD(AMOUNT, 10, '*')

### RPAD

```RPAD(string, int[, string]) -> STRING```

将字符串右侧填充到指定的长度。如果长度比字符串短，则字符串将被截断。如果未设置填充字符串，则使用空格填充。

示例:

RPAD(TEXT, 10, '-')

### LTRIM

```LTRIM(string[, characterToTrimString]) -> STRING```

移除字符串中所有前导空格或其他指定的字符。

示例:

LTRIM(NAME)

### RTRIM

```RTRIM(string[, characterToTrimString]) -> STRING```

移除字符串中所有尾随空格或其他指定的字符。

示例:

RTRIM(NAME)

### TRIM

```TRIM(string[, characterToTrimString]) -> STRING```

移除字符串中所有前导空格和尾随空格或其他指定的字符。

示例:

TRIM(NAME)

### REGEXP_REPLACE

```REGEXP_REPLACE(inputString, regexString, replacementString[, flagsString]) -> STRING```

替换与正则表达式匹配的每个子字符串。详情请参阅 Java String.replaceAll() 方法。如果任何参数为 null（除了可选的 flagsString 参数），则结果为 null。

标志值限于 'i'、'c'、'n'、'm'。其他符号会引发异常。可以在一个 flagsString 参数中使用多个符号（例如 'im'）。后面的标志会覆盖前面的标志，例如 'ic' 等同于区分大小写匹配 'c'。

'i' 启用不区分大小写匹配（Pattern.CASE_INSENSITIVE）

'c' 禁用不区分大小写匹配（Pattern.CASE_INSENSITIVE）

'n' 允许句点匹配换行符（Pattern.DOTALL）

'm' 启用多行模式（Pattern.MULTILINE）

示例:

REGEXP_REPLACE('Hello    World', ' +', ' ')
REGEXP_REPLACE('Hello WWWWorld', 'w+', 'W', 'i')

### REGEXP_LIKE

```REGEXP_LIKE(inputString, regexString[, flagsString]) -> BOOLEAN```

将字符串与正则表达式匹配。详情请参阅 Java Matcher.find() 方法。如果任何参数为 null（除了可选的 flagsString 参数），则结果为 null。

标志值限于 'i'、'c'、'n'、'm'。其他符号会引发异常。可以在一个 flagsString 参数中使用多个符号（例如 'im'）。后面的标志会覆盖前面的标志，例如 'ic' 等同于区分大小写匹配 'c'。

'i' 启用不区分大小写匹配（Pattern.CASE_INSENSITIVE）

'c' 禁用不区分大小写匹配（Pattern.CASE_INSENSITIVE）

'n' 允许句点匹配换行符（Pattern.DOTALL）

'm' 启用多行模式（Pattern.MULTILINE）

示例:

REGEXP_LIKE('Hello    World', '[A-Z ]*', 'i')

### REGEXP_SUBSTR

```REGEXP_SUBSTR(inputString, regexString[, positionInt, occurrenceInt, flagsString, groupInt]) -> STRING```

将字符串与正则表达式匹配，并返回匹配的子字符串。详情请参阅 java.util.regex.Pattern 和相关功能。

参数 position 指定匹配应该从 inputString 的哪里开始。Occurrence 指示在 inputString 中搜索 pattern 的哪个出现。

标志值限于 'i'、'c'、'n'、'm'。其他符号会引发异常。可以在一个 flagsString 参数中使用多个符号（例如 'im'）。后面的标志会覆盖前面的标志，例如 'ic' 等同于区分大小写匹配 'c'。

'i' 启用不区分大小写匹配（Pattern.CASE_INSENSITIVE）

'c' 禁用不区分大小写匹配（Pattern.CASE_INSENSITIVE）

'n' 允许句点匹配换行符（Pattern.DOTALL）

'm' 启用多行模式（Pattern.MULTILINE）

如果模式具有组，则可以使用 group 参数指定要返回的组。

示例:

REGEXP_SUBSTR('2020-10-01', '\d{4}')
REGEXP_SUBSTR('2020-10-01', '(\d{4})-(\d{2})-(\d{2})', 1, 1, NULL, 2)

### REPEAT

```REPEAT(string, int) -> STRING```

将字符串按指定次数重复后返回。

示例:

REPEAT(NAME || ' ', 10)

### REPLACE

```REPLACE(string, searchString[, replacementString]) -> STRING```

在文本中替换所有出现的搜索字符串为另一个字符串。如果没有指定替换字符串，则从原始字符串中移除搜索字符串。如果任何参数为 null，则结果为 null。

示例:

REPLACE(NAME, ' ')


### SPLIT

```SPLIT(string, delimiterString) -> ARRAY<STRING>```

将字符串切分成数组。

示例:

select SPLIT(test,';') as arrays

### MURMUR64

```MURMUR64(string) -> LONG```

计算输入字符串的 MurmurHash 128 哈希值，并返回低 64 位作为长整型值。MurmurHash 是一种非加密哈希函数，适用于一般的基于哈希的查找。此方法返回一个长整型值，如果输入参数为 null，则返回 null。

示例:

MURMUR64('hello world')
MURMUR64(NAME)

### MD5

```MD5(string|binary) -> STRING```

计算输入字符串或二进制值的 MD5 哈希值，返回 32 字符的小写十六进制字符串，与 Hive 的 `md5` 函数兼容。如果输入参数为 null，则返回 null。

示例:

MD5('hello world')
MD5(NAME)

### SOUNDEX

```SOUNDEX(string) -> STRING```

表示字符串发音。此方法返回一个字符串，如果参数为 null，则返回 null。有关更多信息，请参阅 https://en.wikipedia.org/wiki/Soundex 。

示例:

SOUNDEX(NAME)

### SPACE

```SPACE(int) -> STRING```

返回由一定数量的空格组成的字符串。

示例:

SPACE(80)

### SUBSTRING / SUBSTR

```SUBSTRING | SUBSTR (string, startInt[, lengthInt ]) -> STRING```

返回从指定位置开始的字符串的子串。如果起始索引为负数，则相对于字符串的末尾计算起始索引。长度是可选的。

示例:

CALL SUBSTRING('[Hello]', 2);
CALL SUBSTRING('hour', 3, 2);

### TO_CHAR

```TO_CHAR(value[, formatString]) -> STRING```

Oracle 兼容的 TO_CHAR 函数可用于格式化时间戳、数字或文本。

示例:

CALL TO_CHAR(SYS_TIME, 'yyyy-MM-dd HH:mm:ss')

### TRANSLATE

```TRANSLATE(value, searchString, replacementString) -> STRING```

Oracle 兼容的 TRANSLATE 函数用于将字符串中的一系列字符替换为另一组字符。

示例:

CALL TRANSLATE('Hello world', 'eo', 'EO')

## Numeric Functions

### ABS

```ABS(numeric) -> NUMERIC (same type)```

返回指定值的绝对值。返回的值与参数的数据类型相同。

请注意，TINYINT、SMALLINT、INT 和 BIGINT 数据类型无法表示它们的最小负值的绝对值，因为它们的负值比正值多。例如，对于 INT 数据类型，允许的值范围是从 -2147483648 到 2147483647。ABS(-2147483648) 应该是 2147483648，但是这个值对于这个数据类型是不允许的。这会导致异常。为了避免这种情况，请将此函数的参数转换为更高的数据类型。

示例:

ABS(I)

### ACOS

```ACOS(numeric) -> DOUBLE```

计算反余弦值。另请参阅 Java Math.acos。

示例:

ACOS(D)

### ARRAY_MAX

```ARRAY_MAX(ARRAY) -> type(array element)```

MAX 函数返回表达式的最大值。

`Sql` 转换使用 `engine = ZETA`（默认值）或 `INTERNAL` 时，整数数组（包括 BIGINT）、
DECIMAL 数组及这两类值混合的数组在比较时不会转换为浮点数。这适用于 Zeta、Flink 和
Spark 执行引擎；SQL 引擎选项与执行引擎是不同的概念。
结果保留所选元素的类型，以及 DECIMAL 元素的小数位数。忽略 null 元素；数组为 null、
空数组或所有元素均为 null 时返回 null。值相等时保留第一个元素。
FLOAT 和 DOUBLE 数组保持现有排序规则：NaN 大于其他所有值，正零大于负零。
仅包含 Byte、Short、Integer 和 Long 值的数组使用精确整数比较。
同时包含 BigDecimal 时，这些整数值按精确十进制数进行比较。
只要包含 Float、Double 或其他 Number 子类型（包括 BigInteger），整个数组仍使用原有的
double 比较，较大或相近的值可能损失精度。此行为不改变数组构造、声明的元素类型或输入类型转换。

示例:

ARRAY_MAX(I)

### ARRAY_MIN

```ARRAY_MIN(ARRAY) -> type(array element)```

MIN 函数返回表达式的最小值。

`Sql` 转换使用 `engine = ZETA` 或 `INTERNAL` 时，采用与 `ARRAY_MAX` 相同的精度、null
处理和排序规则，但选择最小元素。

示例:

ARRAY_MIN(I)


### ASIN

```ASIN(numeric) -> DOUBLE```

计算反正弦值。另请参阅 Java Math.asin。

示例:

ASIN(D)

### ATAN

```ATAN(numeric) -> DOUBLE```

计算反正切值。另请参阅 Java Math.atan。

示例:

ATAN(D)

### ATAN2

```ATAN2(numeric, numeric) -> DOUBLE```

计算两个参数商的反正切值。另请参阅 Java Math.atan2。

示例:

ATAN2(Y, X)

### COS

```COS(numeric) -> DOUBLE```

计算三角余弦值。另请参阅 Java Math.cos。

示例:

COS(ANGLE)

### COSH

```COSH(numeric) -> DOUBLE```

计算双曲余弦值。另请参阅 Java Math.cosh。

示例:

COSH(X)

### COT

```COT(numeric) -> DOUBLE```

计算三角余切值（1/TAN(角度)）。另请参阅 Java Math.* 函数。

示例:

COT(ANGLE)

### SIN

```SIN(numeric) -> DOUBLE```

计算三角正弦值。另请参阅 Java Math.sin。

示例:

SIN(ANGLE)

### SINH

```SINH(numeric) -> DOUBLE```

计算双曲正弦值。另请参阅 Java Math.sinh。

示例:

SINH(ANGLE)

### TAN

```TAN(numeric) -> DOUBLE```

计算三角正切值。另请参阅 Java Math.tan。

示例:

TAN(ANGLE)

### TANH

```TANH(numeric) -> DOUBLE```

计算双曲正切值。另请参阅 Java Math.tanh。

示例:

TANH(X)

### MOD

```MOD(dividendNumeric, divisorNumeric ) -> type(divisorNumeric)```

取模运算表达式。

结果与除数的类型相同。如果任一参数为 NULL，则结果为 NULL。如果除数为 0，则会引发异常。结果与被除数的符号相同，或者等于 0。

通常情况下，参数应具有标度 0，但 H2 并不要求。

示例:

MOD(A, B)

### CEIL / CEILING

```CEIL | CEILING (numeric) -> NUMERIC (same type, scale 0)```

返回大于或等于参数的最小整数值。该方法返回与参数相同类型的值，但标度设置为 0，并且如果适用，则调整精度。

示例:

CEIL(A)

### EXP

```EXP(numeric) -> DOUBLE```

请参阅 Java Math.exp。

示例:

EXP(A)

### FLOOR

```FLOOR(numeric) -> NUMERIC (same type, scale 0)```

返回小于或等于参数的最大整数值。该方法返回与参数相同类型的值，但标度设置为 0，并且如果适用，则调整精度。

示例:

FLOOR(A)

### LN

```LN(numeric) -> DOUBLE```

计算自然对数（以 e 为底）的双精度浮点数值。参数必须是一个正数值。

示例:

LN(A)

### LOG

```LOG(baseNumeric, numeric) -> DOUBLE```

计算以指定底数的对数，返回一个双精度浮点数。两个参数都必须是正数值，且底数不能等于 1。`LOG` 必须且只能传入两个参数；自然对数请使用 `LN`，以 10 为底请使用 `LOG10`。

示例:

LOG(2, A)

### LOG10

```LOG10(numeric) -> DOUBLE```

计算以 10 为底的对数，返回一个双精度浮点数。参数必须是一个正数值。

示例:

LOG10(A)

### RADIANS

```RADIANS(numeric) -> DOUBLE```

请参阅 Java Math.toRadians。

示例:

RADIANS(A)

### SQRT

```SQRT(numeric) -> DOUBLE```

请参阅 Java Math.sqrt。

示例:

SQRT(A)

### PI

```PI() -> DOUBLE```

请参阅 Java Math.PI。

示例:

PI()

### POWER

```POWER(numeric, numeric) -> DOUBLE```

请参阅 Java Math.pow。

示例:

POWER(A, B)

### RAND / RANDOM

```RAND | RANDOM([ int ]) -> DOUBLE```

返回一个介于 0（包括）和 1（不包括）之间的伪随机双精度浮点数。每次调用都会使用新的随机数生成器；如果传入参数，该参数将作为本次调用的随机种子，因此相同种子会得到确定性的结果。

示例:

RAND()

### ROUND

```ROUND(numeric[, digitsInt]) -> NUMERIC (same type)```

四舍五入到指定的小数位数。该方法返回与参数相同类型的值，但如果适用，则调整精度和标度。

请注意，当 `digitsInt` 为负数且参数为整数类型时，舍入后的值可能超出该类型的取值范围。例如，ROUND(2147483647, -1) 应该是 2147483650，但是这个值对于 INT 数据类型是不允许的。这会导致异常。为了避免这种情况，请将此函数的参数转换为更高的数据类型。CEIL 和 FLOOR 会以同样的方式溢出；TRUNC 向零舍入，因此不会溢出。

示例:

ROUND(N, 2)

### SIGN

```SIGN(numeric) -> INT```

如果值小于 0，则返回 -1；如果值为零或 NaN，则返回 0；否则返回 1。

示例:

SIGN(N)

### TRUNC

```TRUNC | TRUNCATE(numeric[, digitsInt]) -> NUMERIC (same type)```

当指定了一个数值参数时，将其截断为指定的数字位数（接近0的下一个值），并返回与参数相同类型的值，但如果适用，则调整精度和标度。

示例:

TRUNC(N, 2)

### TRIM_SCALE

```TRIM_SCALE(numeric) -> NUMERIC (same type)```

通过删除尾数部分的零来降低值的刻度（小数位数），并调整小数位数。

示例:

TRIM_SCALE(N)

## Time and Date Functions

### CURRENT_DATE

```CURRENT_DATE [()] -> DATE```

返回当前日期。

这些函数在事务（默认）或命令内部返回相同的值，具体取决于数据库模式。

示例:

CURRENT_DATE

### CURRENT_TIME

```CURRENT_TIME [()] -> TIME```

返回带有系统时区的当前时间。实际可用的最大精度取决于操作系统和 JVM，可以是 3（毫秒）或更高。在 Java 9 之前不支持更高的精度。

示例:

CURRENT_TIME

### CURRENT_TIMESTAMP / NOW

```CURRENT_TIMESTAMP[()] | NOW() -> TIMESTAMP```

返回带有系统时区的当前时间戳。实际可用的最大精度取决于操作系统和 JVM，可以是 3（毫秒）或更高。在 Java 9 之前不支持更高的精度。

示例:

CURRENT_TIMESTAMP

### DATEADD / TIMESTAMPADD

```DATEADD | TIMESTAMPADD(dateAndTime, addIntLong, datetimeFieldString) -> type(dateAndTime)```

将单位添加到日期时间值中。datetimeFieldString 表示单位。使用负值来减去单位。当操作毫秒、微秒或纳秒时，addIntLong 可能是一个 long 值，否则其范围被限制为 int。如果单位与指定值兼容，则此方法返回与指定值相同类型的值。如果指定的字段是 HOUR、MINUTE、SECOND、MILLISECOND 等，而值是 DATE 值，DATEADD 返回组合的 TIMESTAMP。对于 TIME 值，不允许使用 DAY、MONTH、YEAR、WEEK 等字段。

示例:

DATEADD(CREATED, 1, 'MONTH')

### DATEDIFF

```DATEDIFF(aDateAndTime, bDateAndTime, datetimeFieldString) -> LONG```

返回两个日期时间值之间跨越的单位边界数。datetimeField 表示单位。

示例:

DATEDIFF(T1.CREATED, T2.CREATED, 'MONTH')

### DATE_TRUNC

```DATE_TRUNC (dateAndTime, datetimeFieldString) -> dateAndTime (same type)```

将指定的日期时间值截断到指定的字段。

示例:

DATE_TRUNC(CREATED, 'DAY');

### DAYNAME

```DAYNAME(dateAndTime) -> STRING```

返回星期几的名称（英文）。

示例:

DAYNAME(CREATED)

### DAY_OF_MONTH

```DAY_OF_MONTH(dateAndTime) -> INT```

返回月份中的日期（1-31）。

示例:

DAY_OF_MONTH(CREATED)

### DAY_OF_WEEK

```DAY_OF_WEEK(dateAndTime) -> INT```

返回星期几的数值（1-7）（星期一至星期日）。结果始终基于 ISO 定义（星期一为 1，星期日为 7），不受系统区域设置影响。

示例:

DAY_OF_WEEK(CREATED)

### DAY_OF_YEAR

```DAY_OF_YEAR(dateAndTime) -> INT```

返回一年中的日期（1-366）。

示例:

DAY_OF_YEAR(CREATED)

### EXTRACT

```EXTRACT ( datetimeField FROM dateAndTime) -> INT```

从日期/时间值中返回特定时间单位的值。所有字段（包括 EPOCH）均返回 `INT`。注意 EPOCH 秒数会被截断为 32 位整数，2038-01-19（UTC）之后的时间戳会发生溢出。

EXTRACT函数支持以下字段名：

- `CENTURY`：世纪；对于interval值，年份字段除以100
- `DAY`：月份中的日期（1-31）；对于interval值，表示天数
- `DECADE`：年份字段除以10
- `DOW` 或 `DAYOFWEEK`：星期几，从周日（0）到周六（6）
- `DOY`：一年中的第几天（1-365/366）
- `EPOCH`：对于timestamp值，表示自1970-01-01 00:00:00以来的秒数；对于interval值，表示总秒数
- `HOUR`：小时字段（0-23）
- `ISODOW`：星期几，从周一（1）到周日（7），符合ISO 8601标准
- `ISOYEAR`：ISO 8601周编号年份
- `MICROSECONDS`：当前秒内的微秒字段（0-999999），不包含整秒部分
- `MILLENNIUM`：千年；对于interval值，年份字段除以1000
- `MILLISECOND`：当前秒内的毫秒字段（0-999），不包含整秒部分
- `MINUTE`：分钟字段（0-59）
- `MONTH`：年份中的月份（1-12）；对于interval值，月份对12取模（0-11）
- `QUARTER`：日期所在的季度（1-4）
- `SECOND`：秒字段，包括任何小数秒
- `WEEK`：基于 ISO 周定义的一年中的周数（每周从周一开始，新年中至少含 4 天的第一周为第 1 周，因此第 1 周可能从上一年的 12 月开始）；1 月上旬属于上一年最后一个 ISO 周的日期返回 0（0-53）
- `YEAR`：年份字段

EXTRACT函数支持以下四种DateTime字面量类型：

- `DATE`：用于从日期字面量中提取日期组件
  ```sql
  EXTRACT(YEAR FROM DATE '2025-05-21')
  ```

- `TIME`：用于从时间字面量中提取时间组件
  ```sql
  EXTRACT(HOUR FROM TIME '17:57:40')
  ```

- `TIMESTAMP`：用于从时间戳字面量中提取日期和时间组件
  ```sql
  EXTRACT(YEAR FROM TIMESTAMP '2025-05-21T17:57:40')
  ```

- `TIMESTAMP WITH TIMEZONE`：用于从带时区的时间戳字面量中提取组件
  ```sql
  EXTRACT(HOUR FROM TIMESTAMPTZ '2025-05-21T17:57:40+08:00')
  ```

示例：

```sql
EXTRACT(YEAR FROM TIMESTAMP '2001-02-16 20:38:40')
EXTRACT(HOUR FROM TIMESTAMP '2001-02-16 20:38:40')
EXTRACT(DOW FROM TIMESTAMP '2001-02-16 20:38:40')
EXTRACT(YEAR FROM eventTime)
EXTRACT(HOUR FROM eventTime)
EXTRACT(DOW FROM eventTime)
```

### FORMATDATETIME

```FORMATDATETIME (dateAndTime, formatString) -> STRING```

将日期、时间或时间戳格式化为字符串。最重要的格式字符包括：y（年）、M（月）、d（日）、H（时）、m（分）、s（秒）。有关格式的详细信息，请参阅 java.time.format.DateTimeFormatter。

月份、星期、纪元、季度和上午/下午的名称始终以英文输出，因此结果不依赖于运行该转换的工作节点的默认语言环境。所以 `FORMATDATETIME(dt, 'EEEE')` 与 `DAYNAME(dt)` 一致，`FORMATDATETIME(dt, 'MMMM')` 与 `MONTHNAME(dt)` 一致。

该固定语言环境同时决定周规则，因此本地化字段 `Y`（基于周的年份）、`w`、`W` 以及数字形式的星期 `e` 和 `c`，在所有节点上都按“一周从星期日开始、第一周只需包含 1 天”解析。如果某个值完全不应依赖周规则，请使用 `y`、`M`、`d` 以及一年中的第几天 `D`。



示例:

CALL FORMATDATETIME(CREATED, 'yyyy-MM-dd HH:mm:ss')

### HOUR

```HOUR(dateAndTime) -> INT```

从日期/时间值中返回小时（0-23）。

示例:

HOUR(CREATED)

### MINUTE

```MINUTE(dateAndTime) -> INT```

从日期/时间值中返回分钟（0-59）。

该函数已经被弃用，请使用 EXTRACT 替代。

示例:

MINUTE(CREATED)

### MONTH

```MONTH(dateAndTime) -> INT```

从日期/时间值中返回月份（1-12）。

该函数已经被弃用，请使用 EXTRACT 替代。

示例:

MONTH(CREATED)

### MONTHNAME

```MONTHNAME(dateAndTime) -> STRING```

返回月份的名称（英文）。

示例:

MONTHNAME(CREATED)

### IS_DATE

```IS_DATE(string, formatString) -> BOOLEAN```
验证字符串是否可以使用指定的格式模式解析为日期/时间值。

**支持的格式模式:**

日期时间格式:
- `yyyy-MM-dd HH:mm:ss` - 标准日期时间格式
- `yyyy-MM-dd HH:mm:ss.SSS` - 带毫秒的日期时间
- `yyyy-MM-dd'T'HH:mm:ss` - ISO 8601 日期时间格式
- `yyyy-MM-dd'T'HH:mm:ss.SSS` - 带毫秒的 ISO 8601 日期时间
- `yyyy/MM/dd HH:mm:ss` - 带斜杠分隔符的日期时间
- `yyyy/MM/dd HH:mm:ss.SSS` - 带斜杠分隔符和毫秒的日期时间
- `yyyyMMddHHmmss` - 紧凑日期时间格式

日期格式:
- `yyyy-MM-dd` - ISO 8601 日期格式
- `yyyy/MM/dd` - 带斜杠分隔符的日期
- `yyyyMMdd` - 紧凑日期格式

时间格式:
- `HH:mm:ss` - 标准时间格式
- `HH:mm:ss.SSS` - 带毫秒的时间
- `HHmmss` - 紧凑时间格式

示例:

```sql
CALL IS_DATE('2021-04-08 13:34:45', 'yyyy-MM-dd HH:mm:ss')
-- 返回 true

CALL IS_DATE('2021/04/08', 'yyyy/MM/dd')
-- 返回 true

CALL IS_DATE('20210408', 'yyyyMMdd')
-- 返回 true

-- 与 TO_DATE 保持一致
SELECT CASE
  WHEN IS_DATE(date_string, 'yyyy-MM-dd HH:mm:ss')
  THEN TO_DATE(date_string, 'yyyy-MM-dd HH:mm:ss')
  ELSE NULL
END as parsed_date
```

### PARSEDATETIME / TO_DATE

```PARSEDATETIME | TO_DATE(string, formatString) -> TIMESTAMP | DATE | TIME```

使用指定的格式模式将字符串解析为日期/时间值

**支持的格式模式:**

日期时间格式 (返回 TIMESTAMP):
- `yyyy-MM-dd HH:mm:ss` - 标准日期时间格式
- `yyyy-MM-dd HH:mm:ss.SSS` - 带毫秒的日期时间
- `yyyy-MM-dd'T'HH:mm:ss` - ISO 8601 日期时间格式
- `yyyy-MM-dd'T'HH:mm:ss.SSS` - 带毫秒的 ISO 8601 日期时间
- `yyyy/MM/dd HH:mm:ss` - 带斜杠分隔符的日期时间
- `yyyy/MM/dd HH:mm:ss.SSS` - 带斜杠分隔符和毫秒的日期时间
- `yyyyMMddHHmmss` - 紧凑日期时间格式

日期格式 (返回 DATE):
- `yyyy-MM-dd` - ISO 8601 日期格式
- `yyyy/MM/dd` - 带斜杠分隔符的日期
- `yyyyMMdd` - 紧凑日期格式

时间格式 (返回 TIME):
- `HH:mm:ss` - 标准时间格式
- `HH:mm:ss.SSS` - 带毫秒的时间
- `HHmmss` - 紧凑时间格式

**注意:** 在格式模式中使用单引号 (`'`) 时(例如 ISO 8601 的 'T' 分隔符)，必须在 SQL 中转义为 `''`。

示例:

```sql
-- 日期时间示例
CALL PARSEDATETIME('2021-04-08 13:34:45', 'yyyy-MM-dd HH:mm:ss')
CALL TO_DATE('2021-04-08T13:34:45', 'yyyy-MM-dd''T''HH:mm:ss')
CALL PARSEDATETIME('2024-06-15 14:30:45.123', 'yyyy-MM-dd HH:mm:ss.SSS')
CALL PARSEDATETIME('2021/04/08 13:34:45', 'yyyy/MM/dd HH:mm:ss')
CALL PARSEDATETIME('20210408133445', 'yyyyMMddHHmmss')

-- 日期示例
CALL TO_DATE('2021-04-08', 'yyyy-MM-dd')
CALL TO_DATE('2021/04/08', 'yyyy/MM/dd')
CALL TO_DATE('20210408', 'yyyyMMdd')

-- 时间示例
CALL PARSEDATETIME('14:30:45', 'HH:mm:ss')
CALL PARSEDATETIME('14:30:45.123', 'HH:mm:ss.SSS')
CALL PARSEDATETIME('143045', 'HHmmss')
```

### QUARTER

```QUARTER(dateAndTime) -> INT```

从日期/时间值中返回季度（1-4）。

示例:

QUARTER(CREATED)

### SECOND

```SECOND(dateAndTime) -> INT```

从日期/时间值中返回秒数（0-59）。

该函数已经被弃用，请使用 EXTRACT 替代。

示例:

SECOND(CREATED)

### WEEK

```WEEK(dateAndTime) -> INT```

返回日期/时间值中一年内的周数（0-53）。

计算采用 ISO 周定义（每周从周一开始，新年中至少含 4 天的第一周为第 1 周，因此第 1 周可能从上一年的 12 月开始），因此 1 月上旬属于上一年最后一个 ISO 周的日期返回 0。例如 2020-01-01 返回 1，因为该周在 2020 年已含 4 天；而 2021-01-01 返回 0，因为该周属于 2020 年。结果不受系统区域设置影响。

示例:

WEEK(CREATED)

### YEAR

```YEAR(dateAndTime) -> INT```

返回日期/时间值中的年份。

示例:

YEAR(CREATED)

### FROM_UNIXTIME

```FROM_UNIXTIME (unixtime, formatString,timeZone) -> STRING```

将从 UNIX 纪元（1970-01-01 00:00:00 UTC）开始的秒数转换为表示该时刻时间戳的字符串。

最重要的格式字符包括：y（年）、M（月）、d（日）、H（时）、m（分）、s（秒）。有关格式的详细信息，请参阅 `java.time.format.DateTimeFormatter`。

文本 pattern 字母（如 `MMM`、`EEE`）按英语解释，不受 worker JVM locale 影响。

`timeZone` 是可选的，默认值为系统的时区。`timezone` 的值可以是一个 `UTC+ 时区偏移`，例如，`UTC+8` 表示亚洲/上海时区，请参阅 https://en.wikipedia.org/wiki/List_of_tz_database_time_zones 。

与 `FORMATDATETIME` 一样，本地化周字段 `Y`、`w`、`W`、`e` 和 `c` 遵循固定的英文周规则。

示例:

// 使用默认时区

CALL FROM_UNIXTIME(1672502400, 'yyyy-MM-dd HH:mm:ss')

or

// 使用指定时区

CALL FROM_UNIXTIME(1672502400, 'yyyy-MM-dd HH:mm:ss','UTC+6')


### UNIX_TIMESTAMP

```UNIX_TIMESTAMP() | UNIX_TIMESTAMP(string[, pattern]) | UNIX_TIMESTAMP(dateTime) -> BIGINT```

将日期时间转换为自 UNIX 纪元（1970-01-01 00:00:00 UTC）起的秒数。是 `FROM_UNIXTIME` 的逆运算。

- 无参数：当前 epoch 秒数。
- 字符串参数：按给定 `pattern`（默认 `yyyy-MM-dd HH:mm:ss`）解析。格式字符参见 `java.time.format.DateTimeFormatter`。
- `dateTime` 参数：TIMESTAMP / TIMESTAMP WITH TIME ZONE / DATE 类型的列。

`dateTime` 与字符串输入按系统时区折算；TIMESTAMP WITH TIME ZONE 值使用其自身偏移。若字符串的 pattern 携带时区偏移（例如 `yyyy-MM-dd HH:mm:ssXXX`），则使用该偏移而非系统时区。无法解析的字符串输入返回 NULL，而不会抛出错误。显式传入 NULL pattern 或非法 pattern 字符串时，对所有输入类型均返回 NULL。`pattern` 参数仅对字符串输入生效，对 typed datetime 参数会被忽略。不含完整日期的 pattern（例如 `HH:mm:ss` 或 `yyyy-MM`）会导致每行都返回 NULL，因为解析器至少需要日期分量。不支持数值输入，返回 NULL；其他非时间类型（例如 TIME、BOOLEAN、BYTES）会抛出错误。超出范围的日（例如 `2023-02-30`）会被调整为该月最后一天，与本类其他日期函数一致。与 `FROM_UNIXTIME` 不同，`UNIX_TIMESTAMP` 不接受时区参数。如需按指定时区转换 datetime，请先用 `AT TIME ZONE` 得到 TIMESTAMP_TZ 值。如果存在同名用户自定义函数（UDF），会被此内置函数遮蔽。文本 pattern 字母（如 `MMM`、`EEE`）按英语解释，不受 worker JVM locale 影响。

示例:

select UNIX_TIMESTAMP('2023-01-01 00:00:00') as ts

select UNIX_TIMESTAMP('2023/01/01 00:00:00', 'yyyy/MM/dd HH:mm:ss') as ts

select UNIX_TIMESTAMP(dt) as ts

-- 按非默认时区转换 TIMESTAMP
select UNIX_TIMESTAMP(dt AT TIME ZONE 'UTC+8') as ts


### AT TIME ZONE

```dateAndTime AT TIME ZONE 'timeZone' -> TIMESTAMP_TZ```

转换一个时间戳值为指定时区的带时区时间戳值。

`timezone` 的值可以是一个 `UTC+ 时区偏移`，例如，`+08:00` 表示亚洲/上海时区，请参阅 https://en.wikipedia.org/wiki/List_of_tz_database_time_zones 。

Example:

local_date_time AT TIME ZONE '+09:00'

offset_date_time AT TIME ZONE 'Pacific/Honolulu'

## 加密函数

### AES_ENCRYPT

```AES_ENCRYPT(value, key[, iv]) -> STRING```

使用 AES/CBC/PKCS5Padding 加密 `value`，返回 Base64 编码的密文。如果 `value` 为 **NULL**，返回 **NULL**。

- `value`：待加密的明文。任何非空标量值都会被转换为字符串；数组与 Map 输入会被拒绝。
- `key`：密钥。如果以 `base64:` 开头，则剩余部分按 Base64 解码为原始 AES 密钥，长度必须为 16、24 或 32 字节（对应 AES-128/192/256）；只有 `base64:` 形式才与 `FieldEncryptTransform` 使用的 `AesCbcEncryptor` 线兼容。其他值按口令处理：对其 UTF-8 字节做一次 SHA-256，取前 16 字节作为 AES-128 密钥，因此支持任意长度的口令。口令模式是无盐的快速 KDF，安全性较低；生产环境请使用随机的 `base64:` 密钥并作为机密保管。`base64:` 密钥与口令不可互换。
- `iv`：可选的初始化向量。提供时，其 UTF-8 字节作为 IV 使用，必须恰好为 16 字节；返回的密文仅包含加密后的字节，调用方需自行保存 IV。省略时，每次调用生成 16 字节随机 IV 并拼接到密文头部，`AES_DECRYPT` 无需显式 IV 即可恢复。显式传入 `NULL` 的 IV 会被拒绝（请改为省略该参数）。

示例:

AES_ENCRYPT(name, 'mySecretPass')

AES_ENCRYPT(name, 'mySecretPass', '1234567890123456')

AES_ENCRYPT(name, 'base64:MTIzNDU2Nzg5MDEyMzQ1Ng==')

SELECT AES_DECRYPT(AES_ENCRYPT(name, 'mySecretPass'), 'mySecretPass') AS name_enc FROM dual

注意:
- CBC 是无认证模式：密钥错误或密文损坏时，约 1/256 的概率会解出垃圾串而非报错，切勿依赖解密报错来判断密钥是否正确。
- 省略 `iv` 时密文是非确定性的（每次调用都会生成新的随机 IV）。如需确定性密文，请显式提供 `iv`。

### AES_DECRYPT

```AES_DECRYPT(value, key[, iv]) -> STRING```

解密 Base64 编码的 AES/CBC/PKCS5Padding 密文。如果 `value` 为 **NULL**，返回 **NULL**。

- `value`：由 `AES_ENCRYPT` 生成的 Base64 密文。
- `key`：密钥，约定与 `AES_ENCRYPT` 相同，必须与加密时使用的密钥一致。
- `iv`：可选的初始化向量。省略时，取解码后前 16 字节作为 IV（即 `AES_ENCRYPT` 未提供 IV 时生成的格式）。提供时，其 UTF-8 字节作为 IV（必须为 16 字节），整个解码负载视为密文。显式传入 `NULL` 的 IV 会被拒绝。

示例:

AES_DECRYPT(cipher, 'mySecretPass')

AES_DECRYPT(AES_ENCRYPT(name, 'mySecretPass'), 'mySecretPass')

AES_DECRYPT(cipher, 'mySecretPass', '1234567890123456')

### SM4_ENCRYPT

```SM4_ENCRYPT(value, key[, iv]) -> BINARY```

使用 SM4/CBC/PKCS5Padding 加密 `value`，返回原始密文字节（BINARY）。如果 `value` 为 **NULL**，返回 **NULL**。Zeta 与 Calcite SQL transform 均支持。

返回值为原始字节，与 `AES_ENCRYPT`/`AES_DECRYPT` 的 Base64 字符串封装刻意不同：输出可与任何符合规范的第三方 SM4/CBC 实现逐字节互通。如需展示或存储，可对结果使用 `TO_BASE64`，但在调用 `SM4_DECRYPT` 前必须先解码回原始字节。

- `value`：待加密的明文。任何非空标量值都会被转换为字符串；数组与 Map 输入会被拒绝。
- `key`：密钥。如果以 `base64:` 开头，则剩余部分按 Base64 解码为原始 SM4 密钥，长度必须恰好为 16 字节（SM4 仅支持 128 位，没有 192/256 变体）。其他值按口令处理：对其 UTF-8 字节做一次 SHA-256，取前 16 字节作为密钥，因此支持任意长度的口令。口令模式是无盐的快速 KDF，安全性较低；生产环境请使用随机的 `base64:` 密钥并作为机密保管。`base64:` 密钥与口令不可互换。
- `iv`：可选的初始化向量。提供时，其 UTF-8 字节作为 IV 使用，必须恰好为 16 字节；返回值仅包含加密后的字节，调用方需自行保存 IV。省略时，每次调用生成 16 字节随机 IV 并拼接到密文头部，`SM4_DECRYPT` 无需显式 IV 即可恢复。显式传入 `NULL` 的 IV 会被拒绝（请改为省略该参数）。

示例:

SM4_ENCRYPT(name, 'mySecretPass')

SM4_ENCRYPT(name, 'mySecretPass', '1234567890123456')

SM4_ENCRYPT(name, 'base64:MTIzNDU2Nzg5MDEyMzQ1Ng==')

SELECT SM4_DECRYPT(SM4_ENCRYPT(name, 'mySecretPass'), 'mySecretPass') AS name_dec FROM dual

注意:
- CBC 是无认证模式：密钥错误或密文损坏时，约 1/256 的概率会解出垃圾串而非报错，切勿依赖解密报错来判断密钥是否正确。
- 省略 `iv` 时密文是非确定性的（每次调用都会生成新的随机 IV）。如需确定性密文，请显式提供 `iv`。

### SM4_DECRYPT

```SM4_DECRYPT(ciphertext, key[, iv]) -> STRING```

解密原始 SM4/CBC/PKCS5Padding 密文字节（BINARY），返回 UTF-8 明文。如果 `ciphertext` 为 **NULL**，返回 **NULL**。Zeta 与 Calcite SQL transform 均支持。

- `ciphertext`：由 `SM4_ENCRYPT` 生成的原始密文字节。不接受 Base64 字符串：`TO_BASE64` 仅用于展示，调用 `SM4_DECRYPT` 前须先解码回原始字节。
- `key`：密钥，约定与 `SM4_ENCRYPT` 相同，必须与加密时使用的密钥一致。
- `iv`：可选的初始化向量。省略时，取密文前 16 字节作为 IV（即 `SM4_ENCRYPT` 未提供 IV 时生成的格式）。提供时，其 UTF-8 字节作为 IV（必须为 16 字节），整个负载视为密文。显式传入 `NULL` 的 IV 会被拒绝。

示例:

SM4_DECRYPT(cipher, 'mySecretPass')

SM4_DECRYPT(SM4_ENCRYPT(name, 'mySecretPass'), 'mySecretPass')

SM4_DECRYPT(cipher, 'mySecretPass', '1234567890123456')

## JSON 函数

### GET_JSON_OBJECT

```GET_JSON_OBJECT(json, path) -> STRING```

从 JSON 字符串中提取值，并以字符串形式返回。在 Zeta 与 Calcite 两种 SQL 引擎中均可用。

支持的 path 语法：

- `$` — 根文档
- `.field` — 对象字段访问
- `[n]` — 数组下标（非负整数）
- `['field']` / `["field"]` — 括号字段访问（用于包含 `.` 或 `[` 的键）

不支持通配符（`[*]`、`.*`）、递归下降（`..`）和过滤表达式（`[?(...)]`）。

返回语义：

- 任一输入为 null（`json` 或 `path`）→ `null`
- 非法 JSON → `null`
- path 未命中 / 数组下标越界 → `null`
- JSON 的 `null` 值 → `null`
- 字符串值 → 去掉外层引号后的字符串内容
- 数字或布尔值 → 转为文本后的值
- 对象或数组 → 该节点的原始（紧凑）JSON 文本

示例：

GET_JSON_OBJECT('{"a":"hello","b":[10,20]}', '$.a')

GET_JSON_OBJECT('{"a":{"b":1}}', '$.a')

GET_JSON_OBJECT('{"b":[10,20]}', '$.b[1]')

SELECT CASE WHEN GET_JSON_OBJECT(name, '$.key1') = 'value1' THEN 'A' ELSE 'B' END AS r FROM dual

## System Functions

### CAST

```CAST(value as dataType) -> dataType```

将一个值转换为另一个数据类型。

支持的数据类型有：STRING | VARCHAR，TINYINT，SMALLINT，INT | INTEGER，LONG | BIGINT，BYTE，FLOAT，DOUBLE，DECIMAL(p,s)，TIMESTAMP | DATETIME，TIMESTAMP_TZ，DATE，TIME，BYTES | BINARY，BOOLEAN

示例:

CAST(NAME AS INT)

CAST(FLAG AS BOOLEAN)

注意：将值转换为布尔数据类型时，遵循以下规则：

1.  如果值可以被解释为布尔字符串（'true' 或 'false'），则返回相应的布尔值。
2.  如果值可以被解释为数值（1 或 0），则对于 1 返回 true，对于 0 返回 false。
3.  如果值无法根据以上规则进行解释，则抛出 TransformException 异常。

注意：转换为 INT | INTEGER 时，如果来源值超出目标类型的取值范围，将抛出 TransformException，
例如 `CAST(3000000000 AS INT)`。对于字符串来源，TINYINT 与 SMALLINT 的行为相同，例如
`CAST('300' AS TINYINT)`。若希望得到 NULL 而不是异常，请使用 TRY_CAST。

收窄来源与浮点来源会在更早的阶段被拒绝：发生在语句准备期间，而不是读取数据行时。
`CAST(double_col AS INT)` 与 `CAST(bigint_col AS TINYINT)` 都会以
`Unsupported CAST FROM ... AS type: ...` 失败，并且 TRY_CAST 不会把这类失败转成 NULL。
小数值只能通过 COALESCE 或 IFNULL 到达整型目标（这两者的目标类型是推断出来的，而不是显式写出的），
此时会向零截断：当 `int_col` 为 NULL 时，`COALESCE(int_col, double_col)` 对 `5.7` 得到 `5`。

BIGINT | LONG 也会以同样方式做范围检查，但只有超出范围的字符串来源会以 cast 的形式到达，例如
`CAST('9223372036854775808' AS BIGINT)`，此时 TRY_CAST 返回 NULL。DECIMAL 与 DOUBLE 来源在语句准备
阶段就会被拒绝，因此它们只能通过 COALESCE 或 IFNULL 到达 BIGINT：当 `bigint_col` 为 NULL 时，
`COALESCE(bigint_col, decimal_col)` 对 `18446744073709551616` 现在会失败，而不再返回 `0`。
由于其中不涉及 cast，TRY_CAST 无法把这种情况转成 NULL。

### TRY_CAST

```TRY_CAST(value as dataType) -> dataType | NULL```

该函数类似于 CAST，但当转换失败时，它返回 NULL 而不是抛出异常。

支持的数据类型有：STRING | VARCHAR，TINYINT，SMALLINT，INT | INTEGER，LONG | BIGINT，BYTE，FLOAT，DOUBLE，DECIMAL(p,s)，TIMESTAMP | DATETIME，TIMESTAMP_TZ，DATE，TIME，BYTES | BINARY，BOOLEAN

示例:

TRY_CAST(NAME AS INT)

### COALESCE

```COALESCE(aValue, bValue [,...]) -> type(of first non-null arg)```

返回第一个非空值。如果后续参数与第一个参数的数据类型不同，则会自动转换为第一个参数的类型。

由于目标类型取自第一个参数而不是最宽的类型，后续参数会被收窄到该类型，因此超出范围的值现在会直接失败，而不再回绕。如果希望结果使用最宽的类型，请自己写出转换：`COALESCE(CAST(int_col AS BIGINT), bigint_col)`。`DECIMAL` 或 `DOUBLE` 参数根本无法转换为 `BIGINT`，因此这类情况请改为把更宽的参数放在前面，例如 `COALESCE(decimal_col, bigint_col)`。但重排并非等价替换：当两个参数都非空时，返回哪一个也会随之改变。

示例:

COALESCE(A, B, C)

类型转换示例:

```
-- 如果A是字符串类型而B是整数类型
-- 当A为空时，B会被转换为字符串类型
SELECT COALESCE(A, B) as result FROM my_table
```

### IFNULL

```IFNULL(aValue, bValue) -> type(of first non-null arg)```

返回第一个非空值。如果后续参数与第一个参数的数据类型不同，则会自动转换为第一个参数的类型。

由于目标类型取自第一个参数而不是最宽的类型，后续参数会被收窄到该类型，因此超出范围的值现在会直接失败，而不再回绕。如果希望结果使用最宽的类型，请自己写出转换：`IFNULL(CAST(int_col AS BIGINT), bigint_col)`。`DECIMAL` 或 `DOUBLE` 参数根本无法转换为 `BIGINT`，因此这类情况请改为把更宽的参数放在前面，例如 `IFNULL(decimal_col, bigint_col)`。但重排并非等价替换：当两个参数都非空时，返回哪一个也会随之改变。

示例:

IFNULL(A, B)

### NULLIF

```NULLIF(aValue, bValue) -> type(aValue) | NULL```

如果 'a' 等于 'b'，则返回 NULL，否则返回 'a'。

示例:

NULLIF(A, B)

### IF

```IF(condition, trueValue, falseValue) -> type(of values)```

条件为真时返回 `trueValue`，否则返回 `falseValue`。null 条件视为假（即返回 `falseValue`）。非布尔条件会报错。只计算被选中的分支。

两个值分支可以类型不同：结果类型取两者的公共类型。任一分支为字符串时结果为字符串，另一分支的值按 CAST 语义转换；否则取更宽的数值类型。NULL 分支保持另一分支的类型。

示例:

IF(A > 1, 'A', 'B')

### MULTI_IF

```MULTI_IF(condition1, value1, condition2, value2, ... conditionN, valueN, bValue) -> type(of values)```

返回第一个满足相应条件的值。如果所有条件均为假，则返回最后一个值。

示例:

MULTI_IF(A > 1, 'A', B > 1, 'B', C > 1, 'C', 'D')

### CASE WHEN

```CASE WHEN <condition> THEN <expr> [WHEN ...] [ELSE <expr>] END -> type(of result expressions)```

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
  end as c_number_0
from
  fake
```

用于确定条件是否有效，并根据不同的判断返回不同的值

示例:

case when c_string in ('c_string') then 1 else 0 end

case when c_string in ('c_string') then true else false end

### UUID

```UUID() -> STRING```

通过java函数生成uuid

示例:

select UUID() as seatunnel_uuid


### ARRAY

```ARRAY<T> array(T, ...) -> ARRAY<T>```
创建一个由可变参数元素组成的数组并返回它。这里，T 可以是“列”或“常量”。

示例:

select ARRAY(1,2,3) as arrays
select ARRAY('c_1',2,3.12) as arrays
select ARRAY(column1,column2,column3) as arrays

注意：元素类型会按照数值/字符串提升规则进行统一，支持 string、tinyint、smallint、int、bigint、float、double 等元素类型。详情参见 [集合表达式](sql.md)。

### MAP

```MAP<V> map(key1, value1, key2, value2, ...) -> MAP<K, V>```

由交替出现的键值参数创建一个 Map。参数个数必须为偶数且键不能为 NULL。键在运行时会被转换为字符串，但结果声明的键类型跟随键表达式的类型，因此建议使用字符串键表达式；值类型跟随值表达式。

示例:

select MAP('a', 1, 'b', 2) as maps
select MAP('k1', column1, 'k2', column2) as maps

### LATERAL VIEW
#### EXPLODE
```EXPLODE(array of T) -> rows(value: T)```  
```OUTER EXPLODE(array of T) -> rows(value: T | NULL)```

用于将数组列展开成多行。它通过对数组应用 EXPLODE 函数，为数组中的每个元素生成一个新行。

EXPLODE：将数组列转换为多行。如果数组为 NULL 或为空，则不生成行。

OUTER EXPLODE：当数组为 NULL 或为空时返回 NULL，确保至少生成一行。

EXPLODE(SPLIT(字段名, 分隔符))：使用指定的分隔符将字符串拆分为数组，然后将其展开为多行。

EXPLODE(ARRAY(值1, 值2, ...))：将自定义数组展开为多行。

示例:
```
SELECT * FROM dual
	LATERAL VIEW EXPLODE ( SPLIT ( NAME, ',' ) ) AS NAME
	LATERAL VIEW EXPLODE ( SPLIT ( pk_id, ';' ) ) AS pk_id
	LATERAL VIEW OUTER EXPLODE ( age ) AS age
	LATERAL VIEW OUTER EXPLODE ( ARRAY(1,1) ) AS num
```

## 向量函数

`VECTOR_NORM`、`INNER_PRODUCT`、`COSINE_DISTANCE`、`L1_DISTANCE`、`L2_DISTANCE` 和
`VECTOR_NORMALIZE` 对 float 向量元素使用 double 精度计算中间乘积和差值，
避免有限的大数或小数在 float 中间运算中溢出或下溢。`VECTOR_NORMALIZE` 仍返回 float
元素，输出表示仍可能发生舍入或下溢。空输入和实际零向量的处理方式保持不变。
未增加非有限输入的校验或清理策略；修正有限中间结果也可能影响与非有限元素混合时的结果。

向量函数不会消耗或修改输入向量缓冲区。同一个向量字段可以用于多个表达式，也可以同时作为距离函数的两个参数，并且仍可供下游转换和接收器读取。

### VECTOR_DIMS

```VECTOR_DIMS(vector) -> INT```

返回一个INT值，表示向量中的维数（元素）。

示例:

VECTOR_DIMS(vector)

### VECTOR_NORM

```VECTOR_NORM(vector) -> DOUBLE```

计算向量的L2范数（欧几里得范数），表示向量的长度或大小。

示例:

VECTOR_NORM(vector)

### INNER_PRODUCT

```INNER_PRODUCT(vector1, vector2) -> DOUBLE```

计算两个向量的内积（点积），用于测量向量之间的相似性和投影。

示例:

INNER_PRODUCT(vector1, vector2)

### COSINE_DISTANCE

```COSINE_DISTANCE(vector1, vector2) -> DOUBLE```

返回介于 0 和 1 之间的 DOUBLE 值：

0：相同的向量（完全相似）

1：正交向量（完全不同）

示例:

COSINE_DISTANCE(vector1, vector2)

### L1_DISTANCE

```L1_DISTANCE(vector1, vector2) -> DOUBLE```

计算两个向量之间的曼哈顿（L1）距离。

示例:

L1_DISTANCE(vector1, vector2)

### L2_DISTANCE

```L2_DISTANCE(vector1, vector2) -> DOUBLE```

计算两个向量之间的欧几里得（L2）距离。

示例:

L2_DISTANCE(vector1, vector2)

### VECTOR_REDUCE

```VECTOR_REDUCE(vector_field, target_dimension, method)```

通用向量降维函数，支持多种降维方法。

**参数:**
- `vector_field`: 要降维的向量字段 (VECTOR 类型)
- `target_dimension`: 目标维度 (INTEGER，必须小于源维度)
- `method`: 降维方法 (STRING)：
  - **'TRUNCATE'**: 截断法，通过保留前N个元素来缩减向量维度。这是最简单、最快速的降维方法，但可能会丢失被截断维度中的重要信息。
  - **'RANDOM_PROJECTION'**: 随机投影法，使用高斯随机投影和正态分布的随机矩阵。该方法在降维的同时保持向量间的相对距离，遵循Johnson-Lindenstrauss引理。
  - **'SPARSE_RANDOM_PROJECTION'**: 稀疏随机投影法，矩阵元素大多为零（±√3, 0）。比常规随机投影在计算上更高效，同时保持相似的距离保持特性。

**返回值:** 降维后的 VECTOR 类型

**示例:**
```sql
SELECT id, VECTOR_REDUCE(embedding, 256, 'TRUNCATE') as reduced_embedding FROM table
SELECT id, VECTOR_REDUCE(embedding, 128, 'RANDOM_PROJECTION') as reduced_embedding FROM table
SELECT id, VECTOR_REDUCE(embedding, 64, 'SPARSE_RANDOM_PROJECTION') as reduced_embedding FROM table
```

### VECTOR_NORMALIZE

```VECTOR_NORMALIZE(vector_field)```

将向量归一化为单位长度（模长 = 1）。这对于计算余弦相似度很有用。

**参数:**
- `vector_field`: 要归一化的向量字段 (VECTOR 类型)

**返回值:** VECTOR 类型 - 归一化后的向量

**示例:**
```sql
SELECT id, VECTOR_NORMALIZE(embedding) as normalized_embedding FROM table
```
