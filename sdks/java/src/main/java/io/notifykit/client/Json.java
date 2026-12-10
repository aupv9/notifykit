package io.notifykit.client;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * A small, strict JSON (RFC 8259) reader and writer, so the client needs no JSON library.
 *
 * <p>Values map to {@code Map<String, Object>} (insertion-ordered), {@code List<Object>},
 * {@code String}, {@code Boolean}, {@code null}, and numbers: {@code Integer}, {@code Long} or
 * {@code BigInteger} for integers by size, {@code Double} otherwise ({@code BigDecimal} beyond
 * its range).
 */
final class Json {
    private static final int MAX_DEPTH = 512;

    private Json() {}

    /** A JSON text written as is. */
    record Raw(String json) {}

    /**
     * A parsed value, with the exact text of the member named {@code member} of every object in
     * it, by object (identity).
     */
    record Captured(Object value, IdentityHashMap<Map<String, Object>, String> raw) {
        /** The text of the captured member of {@code object}, or {@code null}. */
        String rawOf(Map<String, Object> object) {
            return raw.get(object);
        }
    }

    static Object parse(String text) {
        Reader reader = new Reader(text);
        Object value = reader.value(0);
        reader.end();
        return value;
    }

    /**
     * Parses {@code text}, also keeping the text of every member named {@code member} as it was
     * sent, so payloads reach the caller byte for byte.
     */
    static Captured parseCapturing(String text, String member) {
        Reader reader = new Reader(text);
        reader.captureKey = member;
        reader.captured = new IdentityHashMap<>();
        Object value = reader.value(0);
        reader.end();
        return new Captured(value, reader.captured);
    }

    static String write(Object value) {
        StringBuilder out = new StringBuilder();
        write(out, value, 0);
        return out.toString();
    }

    private static void write(StringBuilder out, Object value, int depth) {
        if (depth > MAX_DEPTH) {
            throw new NotifyKitException("value nested too deeply (a cycle?) to write as JSON");
        }
        if (value == null) {
            out.append("null");
        } else if (value instanceof Raw raw) {
            out.append(raw.json());
        } else if (value instanceof CharSequence || value instanceof Character) {
            quote(out, value.toString());
        } else if (value instanceof Boolean) {
            out.append(value);
        } else if (value instanceof Number number) {
            writeNumber(out, number);
        } else if (value instanceof Map<?, ?> map) {
            out.append('{');
            boolean first = true;
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                if (!first) {
                    out.append(',');
                }
                first = false;
                quote(out, String.valueOf(entry.getKey()));
                out.append(':');
                write(out, entry.getValue(), depth + 1);
            }
            out.append('}');
        } else if (value instanceof Iterable<?> items) {
            out.append('[');
            boolean first = true;
            for (Object item : items) {
                if (!first) {
                    out.append(',');
                }
                first = false;
                write(out, item, depth + 1);
            }
            out.append(']');
        } else if (value instanceof Object[] items) {
            write(out, java.util.Arrays.asList(items), depth);
        } else {
            throw new NotifyKitException("can't write a " + value.getClass().getName()
                    + " as JSON: use Map, List, String, Number, Boolean or null, or serialize it"
                    + " yourself and pass the JSON text");
        }
    }

    private static void writeNumber(StringBuilder out, Number number) {
        if (number instanceof Double || number instanceof Float) {
            double d = number.doubleValue();
            if (Double.isNaN(d) || Double.isInfinite(d)) {
                throw new NotifyKitException("JSON has no " + d);
            }
            out.append(number);
        } else if (number instanceof BigDecimal decimal) {
            out.append(decimal.toString());
        } else if (number instanceof Integer || number instanceof Long || number instanceof Short
                || number instanceof Byte || number instanceof BigInteger) {
            out.append(number);
        } else {
            // AtomicLong, DoubleAdder, …: their text, if it is a JSON number.
            String text = number.toString();
            if (!text.matches("-?(0|[1-9][0-9]*)(\\.[0-9]+)?([eE][+-]?[0-9]+)?")) {
                throw new NotifyKitException("not a JSON number: " + text);
            }
            out.append(text);
        }
    }

    static void quote(StringBuilder out, String text) {
        out.append('"');
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                case '\b' -> out.append("\\b");
                case '\f' -> out.append("\\f");
                default -> {
                    boolean lone = Character.isHighSurrogate(c)
                            ? i + 1 >= text.length() || !Character.isLowSurrogate(text.charAt(i + 1))
                            : Character.isLowSurrogate(c)
                                    && (i == 0 || !Character.isHighSurrogate(text.charAt(i - 1)));
                    if (c < 0x20 || lone) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        out.append('"');
    }

    private static final class Reader {
        private final String text;
        private int at;
        private String captureKey;
        private IdentityHashMap<Map<String, Object>, String> captured;

        Reader(String text) {
            this.text = text == null ? "" : text;
        }

        NotifyKitException error(String what) {
            return new NotifyKitException("invalid JSON at offset " + at + ": " + what);
        }

        void end() {
            whitespace();
            if (at < text.length()) {
                throw error("unexpected text after the value");
            }
        }

        void whitespace() {
            while (at < text.length()) {
                char c = text.charAt(at);
                if (c != ' ' && c != '\t' && c != '\n' && c != '\r') {
                    return;
                }
                at++;
            }
        }

        boolean peek(char c) {
            return at < text.length() && text.charAt(at) == c;
        }

        void expect(char c) {
            whitespace();
            if (!peek(c)) {
                throw error("expected '" + c + "'");
            }
            at++;
        }

        Object value(int depth) {
            whitespace();
            if (at >= text.length()) {
                throw error("unexpected end");
            }
            char c = text.charAt(at);
            return switch (c) {
                case '{' -> object(depth + 1);
                case '[' -> array(depth + 1);
                case '"' -> string();
                case 't' -> literal("true", Boolean.TRUE);
                case 'f' -> literal("false", Boolean.FALSE);
                case 'n' -> literal("null", null);
                default -> {
                    if (c == '-' || (c >= '0' && c <= '9')) {
                        yield number();
                    }
                    throw error("unexpected '" + c + "'");
                }
            };
        }

        private Object literal(String word, Object value) {
            if (!text.startsWith(word, at)) {
                throw error("expected " + word);
            }
            at += word.length();
            return value;
        }

        Map<String, Object> object(int depth) {
            if (depth > MAX_DEPTH) {
                throw error("nested too deeply");
            }
            expect('{');
            Map<String, Object> map = new LinkedHashMap<>();
            whitespace();
            if (peek('}')) {
                at++;
                return map;
            }
            while (true) {
                whitespace();
                if (!peek('"')) {
                    throw error("expected a member name");
                }
                String key = string();
                expect(':');
                whitespace();
                int start = at;
                map.put(key, value(depth));
                if (captured != null && key.equals(captureKey)) {
                    captured.put(map, text.substring(start, at));
                }
                whitespace();
                if (peek(',')) {
                    at++;
                } else if (peek('}')) {
                    at++;
                    return map;
                } else {
                    throw error("expected ',' or '}'");
                }
            }
        }

        private List<Object> array(int depth) {
            if (depth > MAX_DEPTH) {
                throw error("nested too deeply");
            }
            expect('[');
            List<Object> list = new ArrayList<>();
            whitespace();
            if (peek(']')) {
                at++;
                return list;
            }
            while (true) {
                list.add(value(depth));
                whitespace();
                if (peek(',')) {
                    at++;
                } else if (peek(']')) {
                    at++;
                    return list;
                } else {
                    throw error("expected ',' or ']'");
                }
            }
        }

        private String string() {
            at++; // opening quote
            StringBuilder out = null;
            int start = at;
            while (true) {
                if (at >= text.length()) {
                    throw error("unterminated string");
                }
                char c = text.charAt(at);
                if (c == '"') {
                    String chunk = text.substring(start, at++);
                    return out == null ? chunk : out.append(chunk).toString();
                }
                if (c < 0x20) {
                    throw error("control character in a string");
                }
                if (c != '\\') {
                    at++;
                    continue;
                }
                if (out == null) {
                    out = new StringBuilder();
                }
                out.append(text, start, at);
                at++;
                if (at >= text.length()) {
                    throw error("unterminated escape");
                }
                char escaped = text.charAt(at++);
                switch (escaped) {
                    case '"' -> out.append('"');
                    case '\\' -> out.append('\\');
                    case '/' -> out.append('/');
                    case 'b' -> out.append('\b');
                    case 'f' -> out.append('\f');
                    case 'n' -> out.append('\n');
                    case 'r' -> out.append('\r');
                    case 't' -> out.append('\t');
                    case 'u' -> {
                        if (at + 4 > text.length()) {
                            throw error("short \\u escape");
                        }
                        int code = 0;
                        for (int k = 0; k < 4; k++) {
                            int digit = Character.digit(text.charAt(at + k), 16);
                            if (digit < 0) {
                                throw error("bad \\u escape");
                            }
                            code = code * 16 + digit;
                        }
                        at += 4;
                        // UTF-16 code units: a surrogate pair is two escapes in a row.
                        out.append((char) code);
                    }
                    default -> throw error("bad escape \\" + escaped);
                }
                start = at;
            }
        }

        private Object number() {
            int start = at;
            if (peek('-')) {
                at++;
            }
            if (peek('0')) {
                at++;
            } else if (at < text.length() && text.charAt(at) >= '1' && text.charAt(at) <= '9') {
                digits();
            } else {
                throw error("bad number");
            }
            boolean integer = true;
            if (peek('.')) {
                integer = false;
                at++;
                if (digits() == 0) {
                    throw error("digits expected after '.'");
                }
            }
            if (peek('e') || peek('E')) {
                integer = false;
                at++;
                if (peek('+') || peek('-')) {
                    at++;
                }
                if (digits() == 0) {
                    throw error("digits expected in the exponent");
                }
            }
            String literal = text.substring(start, at);
            if (integer) {
                BigInteger value = new BigInteger(literal);
                if (value.bitLength() < 32) {
                    return value.intValue();
                }
                return value.bitLength() < 64 ? (Object) value.longValue() : value;
            }
            double value = Double.parseDouble(literal);
            return Double.isInfinite(value) ? new BigDecimal(literal) : (Object) value;
        }

        private int digits() {
            int start = at;
            while (at < text.length() && text.charAt(at) >= '0' && text.charAt(at) <= '9') {
                at++;
            }
            return at - start;
        }
    }
}
