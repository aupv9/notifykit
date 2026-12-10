package io.notifykit.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class JsonTest {

    @Test
    void parsesEveryKindOfValue() {
        Object value = Json.parse(" {\"s\":\"x\",\"t\":true,\"f\":false,\"n\":null,\"l\":[1,[],{}],\"o\":{\"k\":\"v\"}} ");
        Map<String, Object> expected = new LinkedHashMap<>();
        expected.put("s", "x");
        expected.put("t", true);
        expected.put("f", false);
        expected.put("n", null);
        expected.put("l", List.of(1, List.of(), Map.of()));
        expected.put("o", Map.of("k", "v"));
        assertEquals(expected, value);
        assertEquals(List.of("s", "t", "f", "n", "l", "o"), new ArrayList<>(((Map<?, ?>) value).keySet()),
                "member order is kept");
    }

    @Test
    void numbersBySize() {
        assertEquals(0, Json.parse("0"));
        assertEquals(0, Json.parse("-0"));
        assertEquals(-42, Json.parse("-42"));
        assertEquals(Integer.MAX_VALUE, Json.parse("2147483647"));
        assertEquals(2147483648L, Json.parse("2147483648"));
        assertEquals(12345678901L, Json.parse("12345678901"));
        assertEquals(Long.MIN_VALUE, Json.parse("-9223372036854775808"));
        assertEquals(new BigInteger("12345678901234567890123"), Json.parse("12345678901234567890123"));
        assertEquals(1.5, Json.parse("1.5"));
        assertEquals(1500.0, Json.parse("1.5e3"));
        assertEquals(-0.0025, Json.parse("-2.5E-3"));
        assertEquals(100.0, Json.parse("1E+2"));
        assertEquals(new BigDecimal("1e400"), Json.parse("1e400"));
    }

    @Test
    void stringEscapesAndUnicode() {
        assertEquals("\"\\/\b\f\n\r\t", Json.parse("\"\\\"\\\\\\/\\b\\f\\n\\r\\t\""));
        assertEquals("é✓", Json.parse("\"\\u00e9\\u2713\""));
        assertEquals("🎉", Json.parse("\"\\ud83c\\udf89\""), "a surrogate pair");
        assertEquals("héllo ✓ 🎉", Json.parse("\"héllo ✓ 🎉\""), "raw UTF-16 passes through");
    }

    @Test
    void rejectsWhatRfc8259Rejects() {
        for (String bad : List.of("", " ", "{", "[1,]", "{\"a\":1,}", "01", "1.", ".5", "1e", "+1", "-",
                "\"unterminated", "\"tab\there\"", "\"\\x\"", "\"\\u12\"", "tru", "nul", "{a:1}",
                "{\"a\" 1}", "[1 2]", "1 2", "{\"a\":1}}", "NaN", "'x'")) {
            assertThrows(NotifyKitException.class, () -> Json.parse(bad), bad);
        }
        String deep = "[".repeat(600) + "]".repeat(600);
        assertThrows(NotifyKitException.class, () -> Json.parse(deep), "nesting is bounded");
    }

    @Test
    void writesValues() {
        Map<String, Object> value = new LinkedHashMap<>();
        value.put("text", "q\"b\\n\n\u0001é🎉");
        value.put("int", 1);
        value.put("long", 12345678901L);
        value.put("big", new BigInteger("12345678901234567890123"));
        value.put("double", 1.5);
        value.put("decimal", new BigDecimal("0.10"));
        value.put("atomic", new AtomicLong(7));
        value.put("bool", true);
        value.put("none", null);
        value.put("list", Arrays.asList(1, null, "x"));
        value.put("array", new Object[] {"a", 2});
        value.put("nested", Map.of("k", List.of()));
        String json = Json.write(value);
        assertEquals("{\"text\":\"q\\\"b\\\\n\\n\\u0001é🎉\",\"int\":1,\"long\":12345678901,"
                + "\"big\":12345678901234567890123,\"double\":1.5,\"decimal\":0.10,\"atomic\":7,\"bool\":true,"
                + "\"none\":null,\"list\":[1,null,\"x\"],\"array\":[\"a\",2],\"nested\":{\"k\":[]}}", json);
        Map<?, ?> back = (Map<?, ?>) Json.parse(json);
        assertEquals("q\"b\\n\n\u0001é🎉", back.get("text"));
        assertEquals("\"\\ud800x\"", Json.write("\ud800x"), "a lone surrogate is escaped");
    }

    @Test
    void refusesWhatIsNotJson() {
        assertThrows(NotifyKitException.class, () -> Json.write(Double.NaN));
        assertThrows(NotifyKitException.class, () -> Json.write(Double.POSITIVE_INFINITY));
        assertThrows(NotifyKitException.class, () -> Json.write(new Object()));
        List<Object> cycle = new ArrayList<>();
        cycle.add(cycle);
        assertThrows(NotifyKitException.class, () -> Json.write(cycle));
    }

    @Test
    void capturesMembersByteForByte() {
        String text = "{\"items\":[{\"id\":\"a\",\"payload\": {\"x\" : 1.50e1, \"payload\": [ ]} ,\"read\":true},"
                + "{\"id\":\"b\"}],\"payload\":null}";
        Json.Captured captured = Json.parseCapturing(text, "payload");
        Map<?, ?> page = (Map<?, ?>) captured.value();
        @SuppressWarnings("unchecked")
        Map<String, Object> first = (Map<String, Object>) ((List<?>) page.get("items")).get(0);
        @SuppressWarnings("unchecked")
        Map<String, Object> second = (Map<String, Object>) ((List<?>) page.get("items")).get(1);
        @SuppressWarnings("unchecked")
        Map<String, Object> top = (Map<String, Object>) page;
        assertEquals("{\"x\" : 1.50e1, \"payload\": [ ]}", captured.rawOf(first));
        assertNull(captured.rawOf(second));
        assertEquals("null", captured.rawOf(top));
        assertEquals(15.0, ((Map<?, ?>) first.get("payload")).get("x"));
    }
}
