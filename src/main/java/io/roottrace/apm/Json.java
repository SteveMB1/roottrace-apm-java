package io.roottrace.apm;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Minimal JSON writer for the ingest payload, plus a reader for the one
 * response this SDK parses: the profiling config. Handles maps, collections,
 * strings, numbers, booleans and null. Map entries whose value is null or a
 * non-finite double are skipped, so optional fields can simply be left null.
 */
final class Json {

    /**
     * Deepest nesting accepted when reading. The config response is two levels
     * deep; anything approaching this is malformed or hostile, and a recursive
     * parser without a depth bound is a stack overflow waiting for one.
     */
    private static final int MAX_DEPTH = 32;

    private Json() {
    }

    /** Thrown for anything that is not well-formed JSON. */
    static final class ParseException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        ParseException(String message) {
            super(message);
        }
    }

    /**
     * Parses a JSON document into Map / List / String / Double / Boolean /
     * null. Deliberately small: the only response this SDK reads is its own
     * profiling config, and pulling in a JSON library for it would break the
     * "no dependencies" promise the rest of the wrapper keeps.
     */
    static Object read(String text) {
        if (text == null) {
            throw new ParseException("empty document");
        }
        Reader reader = new Reader(text);
        reader.skipWhitespace();
        Object value = reader.readValue(0);
        reader.skipWhitespace();
        if (!reader.atEnd()) {
            throw new ParseException("trailing content at offset " + reader.pos);
        }
        return value;
    }

    /** Reads a JSON object, or an empty map when the document is not one. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> readObject(String text) {
        Object value = read(text);
        return value instanceof Map ? (Map<String, Object>) value : new LinkedHashMap<>();
    }

    private static final class Reader {
        private final String src;
        private int pos;

        Reader(String src) {
            this.src = src;
        }

        boolean atEnd() {
            return pos >= src.length();
        }

        void skipWhitespace() {
            while (pos < src.length()) {
                char c = src.charAt(pos);
                if (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
                    pos++;
                } else {
                    return;
                }
            }
        }

        char expect(char expected) {
            if (atEnd() || src.charAt(pos) != expected) {
                throw new ParseException("expected '" + expected + "' at offset " + pos);
            }
            pos++;
            return expected;
        }

        Object readValue(int depth) {
            if (depth > MAX_DEPTH) {
                throw new ParseException("nested too deeply");
            }
            if (atEnd()) {
                throw new ParseException("unexpected end of document");
            }
            char c = src.charAt(pos);
            switch (c) {
                case '{':
                    return readMap(depth);
                case '[':
                    return readList(depth);
                case '"':
                    return readString();
                case 't':
                    return readLiteral("true", Boolean.TRUE);
                case 'f':
                    return readLiteral("false", Boolean.FALSE);
                case 'n':
                    return readLiteral("null", null);
                default:
                    return readNumber();
            }
        }

        Map<String, Object> readMap(int depth) {
            expect('{');
            Map<String, Object> map = new LinkedHashMap<>();
            skipWhitespace();
            if (!atEnd() && src.charAt(pos) == '}') {
                pos++;
                return map;
            }
            while (true) {
                skipWhitespace();
                String key = readString();
                skipWhitespace();
                expect(':');
                skipWhitespace();
                map.put(key, readValue(depth + 1));
                skipWhitespace();
                if (atEnd()) {
                    throw new ParseException("unterminated object");
                }
                char c = src.charAt(pos++);
                if (c == '}') {
                    return map;
                }
                if (c != ',') {
                    throw new ParseException("expected ',' or '}' at offset " + (pos - 1));
                }
            }
        }

        List<Object> readList(int depth) {
            expect('[');
            List<Object> items = new ArrayList<>();
            skipWhitespace();
            if (!atEnd() && src.charAt(pos) == ']') {
                pos++;
                return items;
            }
            while (true) {
                skipWhitespace();
                items.add(readValue(depth + 1));
                skipWhitespace();
                if (atEnd()) {
                    throw new ParseException("unterminated array");
                }
                char c = src.charAt(pos++);
                if (c == ']') {
                    return items;
                }
                if (c != ',') {
                    throw new ParseException("expected ',' or ']' at offset " + (pos - 1));
                }
            }
        }

        String readString() {
            expect('"');
            StringBuilder out = new StringBuilder();
            while (true) {
                if (atEnd()) {
                    throw new ParseException("unterminated string");
                }
                char c = src.charAt(pos++);
                if (c == '"') {
                    return out.toString();
                }
                if (c != '\\') {
                    out.append(c);
                    continue;
                }
                if (atEnd()) {
                    throw new ParseException("unterminated escape");
                }
                char escape = src.charAt(pos++);
                switch (escape) {
                    case '"': out.append('"'); break;
                    case '\\': out.append('\\'); break;
                    case '/': out.append('/'); break;
                    case 'b': out.append('\b'); break;
                    case 'f': out.append('\f'); break;
                    case 'n': out.append('\n'); break;
                    case 'r': out.append('\r'); break;
                    case 't': out.append('\t'); break;
                    case 'u':
                        if (pos + 4 > src.length()) {
                            throw new ParseException("truncated \\u escape");
                        }
                        try {
                            out.append((char) Integer.parseInt(src.substring(pos, pos + 4), 16));
                        } catch (NumberFormatException e) {
                            throw new ParseException("bad \\u escape at offset " + pos);
                        }
                        pos += 4;
                        break;
                    default:
                        throw new ParseException("bad escape '" + escape + "' at offset " + (pos - 1));
                }
            }
        }

        Object readLiteral(String literal, Object value) {
            if (!src.startsWith(literal, pos)) {
                throw new ParseException("bad literal at offset " + pos);
            }
            pos += literal.length();
            return value;
        }

        Double readNumber() {
            int start = pos;
            while (pos < src.length()) {
                char c = src.charAt(pos);
                if ((c >= '0' && c <= '9') || c == '-' || c == '+' || c == '.' || c == 'e' || c == 'E') {
                    pos++;
                } else {
                    break;
                }
            }
            if (start == pos) {
                throw new ParseException("expected a value at offset " + pos);
            }
            try {
                return Double.valueOf(src.substring(start, pos));
            } catch (NumberFormatException e) {
                throw new ParseException("bad number at offset " + start);
            }
        }
    }

    static String write(Object value) {
        StringBuilder sb = new StringBuilder();
        writeValue(sb, value);
        return sb.toString();
    }

    private static void writeValue(StringBuilder sb, Object value) {
        if (value == null) {
            sb.append("null");
        } else if (value instanceof String) {
            writeString(sb, (String) value);
        } else if (value instanceof Boolean) {
            sb.append(value);
        } else if (value instanceof Double || value instanceof Float) {
            double d = ((Number) value).doubleValue();
            sb.append(Double.isFinite(d) ? Double.toString(d) : "null");
        } else if (value instanceof Number) {
            sb.append(value);
        } else if (value instanceof Map) {
            writeObject(sb, (Map<?, ?>) value);
        } else if (value instanceof Collection) {
            writeArray(sb, (Collection<?>) value);
        } else {
            throw new IllegalArgumentException(
                    "cannot serialize " + value.getClass().getName() + " to JSON");
        }
    }

    private static void writeObject(StringBuilder sb, Map<?, ?> map) {
        sb.append('{');
        boolean first = true;
        for (Map.Entry<?, ?> e : map.entrySet()) {
            if (skipField(e.getValue())) {
                continue;
            }
            if (!first) {
                sb.append(',');
            }
            first = false;
            writeString(sb, String.valueOf(e.getKey()));
            sb.append(':');
            writeValue(sb, e.getValue());
        }
        sb.append('}');
    }

    private static boolean skipField(Object value) {
        if (value == null) {
            return true;
        }
        if (value instanceof Double || value instanceof Float) {
            return !Double.isFinite(((Number) value).doubleValue());
        }
        return false;
    }

    private static void writeArray(StringBuilder sb, Collection<?> items) {
        sb.append('[');
        boolean first = true;
        for (Object item : items) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            writeValue(sb, item);
        }
        sb.append(']');
    }

    private static void writeString(StringBuilder sb, String s) {
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"':
                    sb.append("\\\"");
                    break;
                case '\\':
                    sb.append("\\\\");
                    break;
                case '\b':
                    sb.append("\\b");
                    break;
                case '\f':
                    sb.append("\\f");
                    break;
                case '\n':
                    sb.append("\\n");
                    break;
                case '\r':
                    sb.append("\\r");
                    break;
                case '\t':
                    sb.append("\\t");
                    break;
                default:
                    // Escape control chars and non-ASCII; surrogate pairs come
                    // out as two \\u escapes, which JSON accepts.
                    if (c < 0x20 || c > 0x7e) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
            }
        }
        sb.append('"');
    }
}
