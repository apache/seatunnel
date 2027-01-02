/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.transform.sql.zeta.functions;

import org.apache.seatunnel.shade.com.google.common.hash.Hashing;

import org.apache.seatunnel.common.exception.CommonError;
import org.apache.seatunnel.common.exception.CommonErrorCode;
import org.apache.seatunnel.common.utils.DateTimeUtils;
import org.apache.seatunnel.common.utils.DateUtils;
import org.apache.seatunnel.common.utils.EncodingUtils;
import org.apache.seatunnel.transform.exception.TransformException;
import org.apache.seatunnel.transform.sql.zeta.ZetaSQLFunction;

import org.apache.groovy.parser.antlr4.util.StringUtils;

import java.lang.reflect.Array;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.Temporal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public class StringFunction {
    private static final byte[] SOUNDEX_INDEX =
            "71237128722455712623718272\000\000\000\000\000\00071237128722455712623718272"
                    .getBytes(StandardCharsets.ISO_8859_1);

    public static Integer ascii(List<Object> args) {
        String arg = (String) args.get(0);
        if (arg == null || arg.isEmpty()) {
            return null;
        } else {
            return (int) arg.charAt(0);
        }
    }

    public static Long bitLength(List<Object> args) {
        String arg = (String) args.get(0);
        if (arg == null) {
            return null;
        }
        return arg.getBytes(StandardCharsets.UTF_8).length * 8L;
    }

    public static Long charLength(List<Object> args) {
        String arg = (String) args.get(0);
        if (arg == null) {
            return null;
        }
        return (long) arg.length();
    }

    public static Long octetLength(List<Object> args) {
        String arg = (String) args.get(0);
        if (arg == null) {
            return null;
        }
        return (long) arg.getBytes(StandardCharsets.UTF_8).length;
    }

    public static String chr(List<Object> args) {
        Object arg = args.get(0);
        if (arg == null) {
            return null;
        }
        return String.valueOf((char) ((Number) arg).intValue());
    }

    public static String concat(List<Object> args) {
        int i = 0;
        StringBuilder builder = new StringBuilder();
        for (int l = args.size(); i < l; i++) {
            Object v = args.get(i);
            if (v == null) {
                continue;
            }
            builder.append(v);
        }
        return builder.toString();
    }

    public static String concatWs(List<Object> args) {
        int i = 1;
        String separator = (String) args.get(0);
        StringBuilder builder = new StringBuilder();
        boolean f = false;
        for (int l = args.size(); i < l; i++) {
            Object arg = args.get(i);
            if (arg == null) {
                continue;
            }
            if (separator != null) {
                if (f) {
                    builder.append(separator);
                }
                f = true;
            }
            if (arg.getClass().isArray()) {
                int len = Array.getLength(arg);
                List<Object> ll = new ArrayList<>();
                for (int j = 0; j < len; j++) {
                    Object o = Array.get(arg, j);
                    ll.add(o);
                }
                String s =
                        ll.stream()
                                .filter(Objects::nonNull)
                                .map(Object::toString)
                                .collect(Collectors.joining(separator != null ? separator : ""));
                builder.append(s);
            } else {
                builder.append(arg);
            }
        }
        return builder.toString();
    }

    public static String hextoraw(List<Object> args) {
        String arg = (String) args.get(0);
        if (arg == null) {
            return null;
        }
        int len = arg.length();
        if (len % 4 != 0) {
            Map<String, String> params = new HashMap<>();
            params.put("argument", arg);
            params.put("operation", ZetaSQLFunction.HEXTORAW);
            throw new TransformException(CommonErrorCode.ILLEGAL_ARGUMENT, params);
        }
        StringBuilder builder = new StringBuilder(len / 4);
        for (int i = 0; i < len; i += 4) {
            try {
                builder.append((char) Integer.parseInt(arg.substring(i, i + 4), 16));
            } catch (NumberFormatException e) {
                Map<String, String> params = new HashMap<>();
                params.put("argument", arg);
                params.put("operation", ZetaSQLFunction.HEXTORAW);
                throw new TransformException(CommonErrorCode.ILLEGAL_ARGUMENT, params);
            }
        }
        return builder.toString();
    }

    public static String rawtohex(List<Object> args) {
        Object arg = args.get(0);
        if (arg == null) {
            return null;
        }
        if (arg instanceof byte[]) {
            int len = ((byte[]) arg).length;
            byte[] bytes = new byte[len * 2];
            char[] hex = "0123456789abcdef".toCharArray();
            for (int i = 0, j = 0; i < len; i++) {
                int c = ((byte[]) arg)[i] & 0xff;
                bytes[j++] = (byte) hex[c >> 4];
                bytes[j++] = (byte) hex[c & 0xf];
            }
            return new String(bytes, StandardCharsets.ISO_8859_1);
        }
        String s = arg.toString();

        int length = s.length();
        StringBuilder buff = new StringBuilder(4 * length);
        for (int i = 0; i < length; i++) {
            String hex = Integer.toHexString(s.charAt(i) & 0xffff);
            for (int j = hex.length(); j < 4; j++) {
                buff.append('0');
            }
            buff.append(hex);
        }
        return buff.toString();
    }

    public static String toBase64(List<Object> args) {
        if (args.size() > 2) {
            throw new IllegalArgumentException("TO_BASE64 requires one or two arguments");
        }
        Object arg = args.get(0);
        if (arg == null) {
            return null;
        }
        if (arg instanceof byte[]) {
            if (args.size() == 2) {
                throw new IllegalArgumentException(
                        "TO_BASE64 does not support charset for bytes input");
            }
            return Base64.getEncoder().encodeToString((byte[]) arg);
        }
        Charset charset = getBase64Charset(args);
        return Base64.getEncoder().encodeToString(arg.toString().getBytes(charset));
    }

    public static String fromBase64(List<Object> args) {
        if (args.size() > 2) {
            throw new IllegalArgumentException("FROM_BASE64 requires one or two arguments");
        }
        Object arg = args.get(0);
        if (arg == null) {
            return null;
        }
        Charset charset = getBase64Charset(args);
        try {
            return new String(Base64.getDecoder().decode(arg.toString()), charset);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid Base64 content", e);
        }
    }

    private static Charset getBase64Charset(List<Object> args) {
        String charsetName = args.size() == 2 ? (String) args.get(1) : null;
        return EncodingUtils.tryParseCharset(charsetName);
    }

    /**
     * Charset names accepted by {@code ENCODE}/{@code DECODE}. Resolution is case insensitive and
     * accepts no aliases, so behavior does not depend on the JVM's charset registry.
     */
    private static final Map<String, Charset> DOCUMENTED_CHARSETS = documentedCharsets();

    private static Map<String, Charset> documentedCharsets() {
        Map<String, Charset> charsets = new HashMap<>();
        charsets.put("US-ASCII", StandardCharsets.US_ASCII);
        charsets.put("ISO-8859-1", StandardCharsets.ISO_8859_1);
        charsets.put("UTF-8", StandardCharsets.UTF_8);
        charsets.put("UTF-16BE", StandardCharsets.UTF_16BE);
        charsets.put("UTF-16LE", StandardCharsets.UTF_16LE);
        charsets.put("UTF-16", StandardCharsets.UTF_16);
        return Collections.unmodifiableMap(charsets);
    }

    /**
     * Encodes a string into raw bytes with one of the six documented charsets. Requires exactly 2
     * arguments; a null value or charset name returns null instead of raising an error; a
     * non-string value is rejected. Characters the charset cannot represent become {@code '?'}.
     */
    public static byte[] encode(List<Object> args) {
        if (args.size() != 2) {
            throw new IllegalArgumentException("ENCODE requires exactly 2 arguments");
        }
        Object value = args.get(0);
        Object charsetName = args.get(1);
        if (value == null || charsetName == null) {
            return null;
        }
        if (!(value instanceof String)) {
            throw new IllegalArgumentException(
                    "ENCODE expects a string value, unsupported type: "
                            + value.getClass().getName());
        }
        return encode((String) value, (String) charsetName);
    }

    /**
     * Decodes raw bytes into a string with one of the six documented charsets. Requires exactly 2
     * arguments; a null value or charset name returns null instead of raising an error; a
     * non-binary value is rejected. Malformed input sequences are replaced with U+FFFD instead of
     * raising an error.
     */
    public static String decode(List<Object> args) {
        if (args.size() != 2) {
            throw new IllegalArgumentException("DECODE requires exactly 2 arguments");
        }
        Object value = args.get(0);
        Object charsetName = args.get(1);
        if (value == null || charsetName == null) {
            return null;
        }
        if (!(value instanceof byte[])) {
            throw new IllegalArgumentException(
                    "DECODE expects a binary value, unsupported type: "
                            + value.getClass().getName());
        }
        return decode((byte[]) value, (String) charsetName);
    }

    /**
     * Encodes {@code value} into raw bytes using the documented charset named {@code charsetName}.
     * The name must match one of {@link #DOCUMENTED_CHARSETS} ignoring case, with no aliases.
     * Unmappable characters become {@code '?'}.
     */
    public static byte[] encode(String value, String charsetName) {
        return value.getBytes(resolveDocumentedCharset(charsetName));
    }

    /**
     * Decodes {@code value} into a string using the documented charset named {@code charsetName}.
     * The name must match one of {@link #DOCUMENTED_CHARSETS} ignoring case, with no aliases.
     * Malformed sequences are replaced with U+FFFD.
     */
    public static String decode(byte[] value, String charsetName) {
        return new String(value, resolveDocumentedCharset(charsetName));
    }

    /**
     * Resolves a charset name against the six documented names, ignoring case and accepting no
     * aliases; a null, blank or unknown name is rejected with an unsupported-encoding error, so
     * behavior does not depend on the JVM's charset registry.
     */
    public static Charset resolveDocumentedCharset(String charsetName) {
        Charset charset = DOCUMENTED_CHARSETS.get(charsetName.toUpperCase(Locale.ROOT));
        if (charset == null) {
            throw CommonError.unsupportedEncoding(charsetName);
        }
        return charset;
    }

    public static String insert(List<Object> args) {
        String s1 = (String) args.get(0);
        int start = ((Number) args.get(1)).intValue();
        int length = ((Number) args.get(2)).intValue();
        String s2 = (String) args.get(3);
        if (s1 == null) {
            return s2;
        }
        if (s2 == null) {
            return s1;
        }
        int len1 = s1.length();
        int len2 = s2.length();
        start--;
        if (start < 0 || length <= 0 || len2 == 0 || start > len1) {
            return s1;
        }
        if (start + length > len1) {
            length = len1 - start;
        }
        return s1.substring(0, start) + s2 + s1.substring(start + length);
    }

    public static String lower(List<Object> args) {
        String arg = (String) args.get(0);
        if (arg == null) {
            return null;
        }
        return arg.toLowerCase(Locale.ROOT);
    }

    public static String upper(List<Object> args) {
        String arg = (String) args.get(0);
        if (arg == null) {
            return null;
        }
        return arg.toUpperCase(Locale.ROOT);
    }

    public static String left(List<Object> args) {
        String arg = (String) args.get(0);
        if (arg == null) {
            return null;
        }
        int count = ((Number) args.get(1)).intValue();
        if (count < 0) {
            return "";
        }
        if (count > arg.length()) {
            count = arg.length();
        }
        return arg.substring(0, count);
    }

    public static String right(List<Object> args) {
        String arg = (String) args.get(0);
        if (arg == null) {
            return null;
        }
        int count = ((Number) args.get(1)).intValue();
        if (count < 0) {
            return "";
        }
        int length = arg.length();
        if (count > length) {
            count = length;
        }
        return arg.substring(length - count);
    }

    public static Integer location(String functionName, List<Object> args) {
        String search = (String) args.get(0);
        String s = (String) args.get(1);
        if (s == null) {
            return 0;
        }
        int start = 1;
        if (args.size() == 3 && functionName.equalsIgnoreCase(ZetaSQLFunction.LOCATE)) {
            start = ((Number) args.get(2)).intValue();
        }
        if (start < 0) {
            return s.lastIndexOf(search, s.length() + start) + 1;
        }
        return s.indexOf(search, start == 0 ? 0 : start - 1) + 1;
    }

    public static Integer instr(List<Object> args) {
        String s = (String) args.get(0);
        if (s == null) {
            return 0;
        }
        String search = (String) args.get(1);
        int start = 1;
        if (args.size() == 3) {
            start = ((Number) args.get(2)).intValue();
        }
        if (start < 0) {
            return s.lastIndexOf(search, s.length() + start) + 1;
        }
        return s.indexOf(search, start == 0 ? 0 : start - 1) + 1;
    }

    public static String pad(String functionName, List<Object> args) {
        String padding;
        if (args.size() >= 3) {
            padding = (String) args.get(2);
        } else {
            padding = null;
        }
        String v1 = (String) args.get(0);
        if (v1 == null) {
            return null;
        }
        int v2 = ((Number) args.get(1)).intValue();
        return pad(v1, v2, padding, functionName.equalsIgnoreCase(ZetaSQLFunction.RPAD));
    }

    public static String pad(String string, int n, String padding, boolean right) {
        if (n < 0) {
            n = 0;
        }
        if (n < string.length()) {
            return string.substring(0, n);
        } else if (n == string.length()) {
            return string;
        }
        char paddingChar;
        if (padding == null || padding.isEmpty()) {
            paddingChar = ' ';
        } else {
            paddingChar = padding.charAt(0);
        }
        StringBuilder buff = new StringBuilder(n);
        n -= string.length();
        if (right) {
            buff.append(string);
        }
        for (int i = 0; i < n; i++) {
            buff.append(paddingChar);
        }
        if (!right) {
            buff.append(string);
        }
        return buff.toString();
    }

    public static String ltrim(List<Object> args) {
        String arg = (String) args.get(0);
        if (arg == null) {
            return null;
        }
        String sp = null;
        if (args.size() >= 2) {
            sp = (String) args.get(1);
        }
        return trim(arg, true, false, sp);
    }

    public static String rtrim(List<Object> args) {
        String arg = (String) args.get(0);
        if (arg == null) {
            return null;
        }
        String sp = null;
        if (args.size() >= 2) {
            sp = (String) args.get(1);
        }
        return trim(arg, false, true, sp);
    }

    public static String trim(List<Object> args) {
        String arg = (String) args.get(0);
        if (arg == null) {
            return null;
        }
        String sp = null;
        if (args.size() >= 2) {
            sp = (String) args.get(1);
        }
        return trim(arg, true, true, sp);
    }

    public static String[] split(List<Object> args) {
        String arg = (String) args.get(0);
        if (StringUtils.isEmpty(arg)) {
            return null;
        }
        String delimiter = "";
        if (args.size() >= 2) {
            delimiter = (String) args.get(1);
        }
        return arg.split(delimiter);
    }

    public static String trim(String s, boolean leading, boolean trailing, String sp) {
        char space = sp == null || sp.isEmpty() ? ' ' : sp.charAt(0);
        int begin = 0, end = s.length();
        if (leading) {
            while (begin < end && s.charAt(begin) == space) {
                begin++;
            }
        }
        if (trailing) {
            while (end > begin && s.charAt(end - 1) == space) {
                end--;
            }
        }
        // substring() returns self if start == 0 && end == length()
        return s.substring(begin, end);
    }

    public static String regexpReplace(List<Object> args) {
        String input = (String) args.get(0);
        if (input == null) {
            return null;
        }
        String regexp = (String) args.get(1);
        String replacement = (String) args.get(2);
        String regexpMode = null;
        if (args.size() >= 4) {
            regexpMode = (String) args.get(3);
        }
        return regexpReplace(input, regexp, replacement, 1, 0, regexpMode);
    }

    private static String regexpReplace(
            String input,
            String regexp,
            String replacement,
            int position,
            int occurrence,
            String regexpMode) {
        int flags = makeRegexpFlags(regexpMode, false, ZetaSQLFunction.REGEXP_REPLACE);
        Matcher matcher =
                Pattern.compile(regexp, flags).matcher(input).region(position - 1, input.length());
        if (occurrence == 0) {
            return matcher.replaceAll(replacement);
        } else {
            StringBuffer sb = new StringBuffer();
            int index = 1;
            while (matcher.find()) {
                if (index == occurrence) {
                    matcher.appendReplacement(sb, replacement);
                    break;
                }
                index++;
            }
            matcher.appendTail(sb);
            return sb.toString();
        }
    }

    public static Boolean regexpLike(List<Object> args) {
        String input = (String) args.get(0);
        if (input == null) {
            return null;
        }
        String regexp = (String) args.get(1);
        String regexpMode = null;
        if (args.size() >= 3) {
            regexpMode = (String) args.get(2);
        }
        int flags = makeRegexpFlags(regexpMode, false, ZetaSQLFunction.REGEXP_LIKE);
        return Pattern.compile(regexp, flags).matcher(input).find();
    }

    private static int makeRegexpFlags(
            String stringFlags, boolean ignoreGlobalFlag, String functionName) {
        int flags = Pattern.UNICODE_CASE;
        if (stringFlags != null) {
            for (int i = 0; i < stringFlags.length(); ++i) {
                switch (stringFlags.charAt(i)) {
                    case 'i':
                        flags |= Pattern.CASE_INSENSITIVE;
                        break;
                    case 'c':
                        flags &= ~Pattern.CASE_INSENSITIVE;
                        break;
                    case 'n':
                        flags |= Pattern.DOTALL;
                        break;
                    case 'm':
                        flags |= Pattern.MULTILINE;
                        break;
                    case 'g':
                        if (ignoreGlobalFlag) {
                            break;
                        }
                        // $FALL-THROUGH$
                    default:
                        Map<String, String> params = new HashMap<>();
                        params.put("argument", stringFlags);
                        params.put("operation", functionName);
                        throw new TransformException(CommonErrorCode.ILLEGAL_ARGUMENT, params);
                }
            }
        }
        return flags;
    }

    public static String regexpSubstr(List<Object> args) {
        String input = (String) args.get(0);
        if (input == null) {
            return null;
        }
        String regexp = (String) args.get(1);
        if (args.size() == 2) {
            return regexpSubstr(input, regexp, null, null, null, null);
        }
        if (args.size() >= 6) {
            Integer positionArg = null;
            if (args.get(2) != null) {
                positionArg = ((Number) args.get(2)).intValue();
            }
            Integer occurrenceArg = null;
            if (args.get(3) != null) {
                occurrenceArg = ((Number) args.get(3)).intValue();
            }
            String regexpMode = (String) args.get(4);
            Integer subexpressionArg = null;
            if (args.get(5) != null) {
                subexpressionArg = ((Number) args.get(5)).intValue();
            }
            return regexpSubstr(
                    input, regexp, positionArg, occurrenceArg, regexpMode, subexpressionArg);
        }

        return null;
    }

    public static String regexpSubstr(
            String input,
            String regexp,
            Integer positionArg,
            Integer occurrenceArg,
            String regexpMode,
            Integer subexpressionArg) {
        int position = positionArg != null ? positionArg - 1 : 0;
        int requestedOccurrence = occurrenceArg != null ? occurrenceArg : 1;
        int subexpression = subexpressionArg != null ? subexpressionArg : 0;
        int flags = makeRegexpFlags(regexpMode, false, ZetaSQLFunction.REGEXP_SUBSTR);
        Matcher m = Pattern.compile(regexp, flags).matcher(input);

        boolean found = m.find(position);
        for (int occurrence = 1; occurrence < requestedOccurrence && found; occurrence++) {
            found = m.find();
        }

        if (!found) {
            return null;
        } else {
            return m.group(subexpression);
        }
    }

    public static String repeat(List<Object> args) {
        String s = (String) args.get(0);
        if (s == null) {
            return null;
        }
        int count = ((Number) args.get(1)).intValue();
        if (count <= 0) {
            return "";
        }
        int length = s.length();
        StringBuilder builder = new StringBuilder(length * count);
        while (count-- > 0) {
            builder.append(s);
        }
        return builder.toString();
    }

    public static String replace(List<Object> args) {
        String v1 = (String) args.get(0);
        if (v1 == null) {
            return null;
        }
        String v2 = (String) args.get(1);
        String after;
        if (args.size() >= 3) {
            after = (String) args.get(2);
            if (after == null) {
                after = "";
            }
        } else {
            after = "";
        }
        return replaceAll(v1, v2, after);
    }

    public static String replaceAll(String s, String before, String after) {
        int next = s.indexOf(before);
        if (next < 0 || before.isEmpty()) {
            return s;
        }
        StringBuilder buff = new StringBuilder(s.length() - before.length() + after.length());
        int index = 0;
        while (true) {
            buff.append(s, index, next).append(after);
            index = next + before.length();
            next = s.indexOf(before, index);
            if (next < 0) {
                buff.append(s, index, s.length());
                break;
            }
        }
        return buff.toString();
    }

    public static String soundex(List<Object> args) {
        String v1 = (String) args.get(0);
        if (v1 == null) {
            return null;
        }
        return new String(getSoundex(v1), StandardCharsets.ISO_8859_1);
    }

    private static byte[] getSoundex(String s) {
        byte[] chars = {'0', '0', '0', '0'};
        byte lastDigit = '0';
        for (int i = 0, j = 0, l = s.length(); i < l && j < 4; i++) {
            char c = s.charAt(i);
            if (c >= 'A' && c <= 'z') {
                byte newDigit = SOUNDEX_INDEX[c - 'A'];
                if (newDigit != 0) {
                    if (j == 0) {
                        chars[j++] = (byte) (c & 0xdf); // Converts a-z to A-Z
                        lastDigit = newDigit;
                    } else if (newDigit <= '6') {
                        if (newDigit != lastDigit) {
                            chars[j++] = lastDigit = newDigit;
                        }
                    } else if (newDigit == '7') {
                        lastDigit = newDigit;
                    }
                }
            }
        }
        return chars;
    }

    public static String space(List<Object> args) {
        Object arg = args.get(0);
        if (arg == null) {
            return null;
        }

        byte[] chars = new byte[Math.max(0, ((Number) arg).intValue())];
        Arrays.fill(chars, (byte) ' ');
        return new String(chars, StandardCharsets.ISO_8859_1);
    }

    /**
     * Convert date/time objects to standardized string format
     *
     * @param obj the object to convert
     * @return standardized string representation of the date/time object
     */
    private static String convertDateToString(Object obj) {
        if (obj == null) {
            return null;
        }

        // Handle java.util.Date and subclasses (java.sql.Date, java.sql.Timestamp)
        if (obj instanceof Date) {
            Date date = (Date) obj;
            LocalDateTime localDateTime = LocalDateTime.ofInstant(date.toInstant(), ZoneOffset.UTC);
            return DateTimeUtils.toString(
                    localDateTime, DateTimeUtils.Formatter.YYYY_MM_DD_HH_MM_SS);
        }

        // Handle java.time types
        if (obj instanceof LocalDate) {
            LocalDate localDate = (LocalDate) obj;
            return DateUtils.toString(localDate, DateUtils.Formatter.YYYY_MM_DD);
        }

        if (obj instanceof LocalDateTime) {
            LocalDateTime localDateTime = (LocalDateTime) obj;
            return DateTimeUtils.toString(
                    localDateTime, DateTimeUtils.Formatter.YYYY_MM_DD_HH_MM_SS);
        }

        if (obj instanceof OffsetDateTime) {
            OffsetDateTime offsetDateTime = (OffsetDateTime) obj;
            return DateTimeUtils.toString(
                    offsetDateTime, DateTimeUtils.Formatter.YYYY_MM_DD_HH_MM_SS);
        }

        // For Temporal objects that are not specifically handled above
        if (obj instanceof Temporal) {
            Temporal temporal = (Temporal) obj;
            try {
                // Try to format as timestamp first
                return DateTimeUtils.toString(
                        temporal, DateTimeUtils.Formatter.YYYY_MM_DD_HH_MM_SS);
            } catch (Exception e) {
                try {
                    // Fallback to date-only format
                    return DateUtils.toString(temporal, DateUtils.Formatter.YYYY_MM_DD);
                } catch (Exception ex) {
                    // If all else fails, use toString
                    return obj.toString();
                }
            }
        }

        // For non-date objects, convert to string directly
        return obj.toString();
    }

    public static String substring(List<Object> args) {
        Object input = args.get(0);
        if (input == null) {
            return null;
        }

        // Convert date types to standardized string format
        String s = convertDateToString(input);

        int sl = s.length();
        int start = ((Number) args.get(1)).intValue();
        Object v3 = null;
        if (args.size() >= 3) {
            v3 = args.get(2);
        }
        // These compatibility conditions violate the Standard
        if (start == 0) {
            start = 1;
        } else if (start < 0) {
            start = sl + start + 1;
        }
        int end = v3 == null ? Math.max(sl + 1, start) : start + ((Number) v3).intValue();
        // SQL Standard requires "data exception - substring error" when
        // end < start but H2 does not throw it for compatibility
        start = Math.max(start, 1);
        end = Math.min(end, sl + 1);
        if (start > sl || end <= start) {
            return null;
        }
        return s.substring(start - 1, end - 1);
    }

    public static String toChar(List<Object> args) {
        Object arg = args.get(0);
        if (arg == null) {
            return null;
        }
        if (arg instanceof Number) {
            return arg.toString();
        }
        if (arg instanceof Temporal) {
            return DateTimeFunction.formatdatetime(args);
        }
        return arg.toString();
    }

    public static String translate(List<Object> args) {
        String original = (String) args.get(0);
        if (original == null) {
            return null;
        }
        String findChars = (String) args.get(1);
        String replaceChars = (String) args.get(2);
        // if it stays null, then no replacements have been made
        StringBuilder builder = null;
        // if shorter than findChars, then characters are removed
        // (if null, we don't access replaceChars at all)
        int replaceSize = replaceChars == null ? 0 : replaceChars.length();
        for (int i = 0, size = original.length(); i < size; i++) {
            char ch = original.charAt(i);
            int index = findChars.indexOf(ch);
            if (index >= 0) {
                if (builder == null) {
                    builder = new StringBuilder(size);
                    if (i > 0) {
                        builder.append(original, 0, i);
                    }
                }
                if (index < replaceSize) {
                    ch = replaceChars.charAt(index);
                }
            }
            if (builder != null) {
                builder.append(ch);
            }
        }
        return builder == null ? original : builder.toString();
    }

    /**
     * Calculate MurmurHash 128 for the input string and return the lower 64 bits as a long value
     *
     * @param args List containing the input string
     * @return Lower 64 bits of MurmurHash 128 as Long, or null if input is null
     */
    public static Long murmur64(List<Object> args) {
        String arg = (String) args.get(0);
        if (arg == null) {
            return null;
        }
        return Hashing.murmur3_128().hashString(arg, StandardCharsets.UTF_8).asLong();
    }

    /**
     * Computes the MD5 digest of the input and returns it as a 32-character lowercase hexadecimal
     * string, matching Hive's {@code md5(string|binary)}.
     *
     * <p>String inputs are hashed as UTF-8 bytes; binary (byte[]) inputs are hashed as raw bytes.
     * Non-string, non-binary scalar values are converted via {@code toString()} and hashed as
     * UTF-8, mirroring Hive's implicit cast to string. Array values are rejected: SeaTunnel array
     * columns are boxed arrays (e.g. {@code Byte[]}), which would otherwise be hashed as their JVM
     * identity string, producing a nondeterministic value unrelated to the data.
     *
     * @param args list containing a single string, binary, or implicitly castable value
     * @return 32-char lowercase hex MD5 digest, or null if the input is null
     */
    @SuppressWarnings(
            "deprecation") // Guava deprecates MD5 (broken for security); Hive parity requires it
    public static String md5(List<Object> args) {
        if (args.size() != 1) {
            throw new IllegalArgumentException("MD5 expects exactly 1 argument");
        }
        Object arg = args.get(0);
        if (arg == null) {
            return null;
        }
        if (arg instanceof byte[]) {
            return Hashing.md5().hashBytes((byte[]) arg).toString();
        }
        if (arg.getClass().isArray()) {
            throw new IllegalArgumentException(
                    "MD5 expects a scalar string or binary argument, unsupported array type: "
                            + arg.getClass().getName());
        }
        return Hashing.md5().hashString(arg.toString(), StandardCharsets.UTF_8).toString();
    }
}
