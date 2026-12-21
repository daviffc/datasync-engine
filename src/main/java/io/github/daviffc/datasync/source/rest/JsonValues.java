package io.github.daviffc.datasync.source.rest;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Converts Jackson trees to plain Java values: objects become {@link LinkedHashMap}, arrays
 * {@link ArrayList}, integers {@link Long} (or {@link java.math.BigInteger} when they do not fit),
 * decimals {@link java.math.BigDecimal}.
 */
final class JsonValues {

    private JsonValues() {
    }

    static Map<String, Object> toMap(JsonNode object) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (Map.Entry<String, JsonNode> field : object.properties()) {
            map.put(field.getKey(), toJava(field.getValue()));
        }
        return map;
    }

    static Object toJava(JsonNode node) {
        return switch (node.getNodeType()) {
            case OBJECT -> toMap(node);
            case ARRAY -> {
                List<Object> list = new ArrayList<>(node.size());
                node.forEach(element -> list.add(toJava(element)));
                yield list;
            }
            case STRING -> node.textValue();
            case NUMBER -> {
                if (node.isIntegralNumber()) {
                    yield node.canConvertToLong() ? (Object) node.longValue() : node.bigIntegerValue();
                }
                yield node.decimalValue();
            }
            case BOOLEAN -> node.booleanValue();
            case NULL, MISSING -> null;
            case BINARY, POJO -> node.asText();
        };
    }
}
