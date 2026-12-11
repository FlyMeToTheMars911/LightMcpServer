package io.github.lightmcp;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.io.InputStream;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Holds the read-only ETL tool contract and validates its query arguments.
 *
 * @author LightMcpServer contributors
 * @date 2026-12-11
 */
final class EtlMcpTools {
    static final String QUERY = "queryMcpLineageObjects";
    static final String DETAIL = "getMcpLineageObjectDetail";
    static final String TRACE = "traceMcpLineage";

    private static final String TASK = "TASK";
    private static final String TABLE = "TABLE";
    private static final String FILE = "FILE";
    private static final String OBJECT_TYPE = "object_type";
    private static final String TASK_ID = "etl_task_id";
    private static final String TASK_NAME = "task_name";
    private static final String GROUP_ID = "group_id";
    private static final String NODE_ID = "node_id";
    private static final String TABLE_NAME = "table_name";
    private static final String DATABASE_NAME = "database_name";
    private static final String DATASOURCE_NAME = "datasource_name";
    private static final String SCHEMA_NAME = "schema_name";
    private static final String PAGE_NUMBER = "page_no";
    private static final String PAGE_SIZE = "page_size";
    private static final String SCHEMA_ENUM = "enum";
    private static final String SCHEMA_PATTERN = "pattern";
    private static final Set<String> TASK_NAME_KEYS = Set.of(TASK_NAME, GROUP_ID);
    private static final Set<String> TABLE_SEARCH_KEYS = Set.of(TABLE_NAME, DATABASE_NAME, DATASOURCE_NAME, SCHEMA_NAME);
    private static final Set<String> FILE_SEARCH_KEYS = Set.of(TABLE_NAME, DATABASE_NAME);
    private static final Set<String> TABLE_DETAIL_KEYS = Set.of(DATASOURCE_NAME, TABLE_NAME, SCHEMA_NAME);
    private static final Set<String> TOOL_NAMES = Set.of(QUERY, DETAIL, TRACE);
    private static final Pattern NODE_ID_PATTERN = Pattern.compile("[1-9][0-9]{0,18}");
    private static final int DEFAULT_STRING_LIMIT = 256;
    private static final int ASCII_CONTROL_LIMIT = 32;

    private final ArrayNode definitions;
    private final Map<String, JsonNode> inputSchemas;

    /**
     * Loads the advertised tool definitions and their input schemas.
     *
     * @param mapper JSON mapper used by the adapter
     */
    EtlMcpTools(JsonMapper mapper) {
        try (InputStream resource = EtlMcpTools.class.getResourceAsStream("/etl-mcp-tools.json")) {
            if (resource == null) {
                throw new IllegalStateException("Missing bundled ETL MCP tool definitions");
            }
            JsonNode catalog = mapper.readTree(resource);
            JsonNode toolDefinitions = catalog.path("tools");
            JsonNode outputSchema = catalog.path("outputSchema");
            if (!toolDefinitions.isArray() || !outputSchema.isObject()) {
                throw new IllegalStateException("Invalid bundled ETL MCP tool definitions");
            }
            definitions = mapper.createArrayNode();
            Map<String, JsonNode> schemas = new HashMap<>();
            for (JsonNode tool : toolDefinitions) {
                String name = tool.path("name").asString("");
                JsonNode inputSchema = tool.path("inputSchema");
                if (!TOOL_NAMES.contains(name) || !inputSchema.isObject() || schemas.putIfAbsent(name, inputSchema) != null) {
                    throw new IllegalStateException("Invalid bundled ETL MCP tool definition");
                }
                definitions.add(((ObjectNode) tool).set("outputSchema", outputSchema));
            }
            if (!schemas.keySet().equals(TOOL_NAMES)) {
                throw new IllegalStateException("Incomplete bundled ETL MCP tool definitions");
            }
            inputSchemas = Map.copyOf(schemas);
        } catch (IOException failure) {
            throw new IllegalStateException("Unable to read the bundled ETL MCP tool definitions", failure);
        }
    }

    /**
     * Gets the advertised tool definitions.
     *
     * @return definitions in query, detail and trace order
     */
    ArrayNode definitions() {
        return definitions;
    }

    /**
     * Checks whether a name resolves to a fixed ETL operation.
     *
     * @param name requested tool name
     * @return true when the tool is available
     */
    boolean contains(String name) {
        return inputSchemas.containsKey(name);
    }

    /**
     * Validates field types, limits and mutually exclusive locator fields.
     *
     * @param name fixed ETL tool name
     * @param arguments tool input fields
     * @return a user-facing error or null when the input is valid
     */
    String validationError(String name, JsonNode arguments) {
        JsonNode schema = inputSchemas.get(name);
        if (!arguments.isObject()) {
            return "缺少工具所需的查询参数。";
        }
        for (JsonNode required : schema.path("required")) {
            if (!arguments.has(required.stringValue())) {
                return "缺少工具所需的查询参数。";
            }
        }
        JsonNode properties = schema.path("properties");
        Set<String> keys = new HashSet<>();
        for (Map.Entry<String, JsonNode> argument : arguments.properties()) {
            JsonNode spec = properties.path(argument.getKey());
            if (spec.isMissingNode() || !validField(argument.getValue(), spec)) {
                return "查询参数的字段、类型或取值不符合工具约定。";
            }
            keys.add(argument.getKey());
        }
        if (TRACE.equals(name)) {
            return null;
        }
        String type = arguments.path(OBJECT_TYPE).stringValue();
        if (DETAIL.equals(name) && TASK.equals(type)) {
            return keys.equals(Set.of(OBJECT_TYPE, TASK_ID)) ? null : locatorError();
        }
        keys.removeAll(Set.of(OBJECT_TYPE, PAGE_NUMBER, PAGE_SIZE));
        boolean allowed = QUERY.equals(name) ? validQueryLocator(type, keys) : validDetailLocator(type, keys);
        return allowed ? null : locatorError();
    }

    private static boolean validField(JsonNode value, JsonNode spec) {
        return switch (spec.path("type").stringValue()) {
            case "integer" -> value.isIntegralNumber() && value.canConvertToInt()
                    && value.intValue() >= spec.path("minimum").intValue()
                    && value.intValue() <= spec.path("maximum").intValue();
            case "boolean" -> value.isBoolean();
            case "string" -> validString(value, spec);
            default -> false;
        };
    }

    private static boolean validString(JsonNode value, JsonNode spec) {
        if (!value.isString()) {
            return false;
        }
        String text = value.stringValue();
        if (text.isBlank() || text.codePoints().anyMatch(character -> character < ASCII_CONTROL_LIMIT)) {
            return false;
        }
        if (spec.has(SCHEMA_ENUM)) {
            for (JsonNode choice : spec.path(SCHEMA_ENUM)) {
                if (value.equals(choice)) {
                    return true;
                }
            }
            return false;
        }
        if (spec.has(SCHEMA_PATTERN)) {
            return validNodeId(text);
        }
        return text.codePointCount(0, text.length()) <= spec.path("maxLength").asInt(DEFAULT_STRING_LIMIT);
    }

    private static boolean validNodeId(String text) {
        if (!NODE_ID_PATTERN.matcher(text).matches()) {
            return false;
        }
        try {
            Long.parseLong(text);
            return true;
        } catch (NumberFormatException overflow) {
            return false;
        }
    }

    private static boolean validQueryLocator(String type, Set<String> keys) {
        if (TASK.equals(type)) {
            return keys.equals(Set.of(TASK_ID)) || (keys.contains(TASK_NAME) && TASK_NAME_KEYS.containsAll(keys));
        }
        if (keys.contains(NODE_ID)) {
            return keys.equals(Set.of(NODE_ID));
        }
        Set<String> filters = TABLE.equals(type) ? TABLE_SEARCH_KEYS : FILE_SEARCH_KEYS;
        return keys.contains(TABLE_NAME) && filters.containsAll(keys)
                && (!keys.contains(SCHEMA_NAME) || keys.contains(DATASOURCE_NAME));
    }

    private static boolean validDetailLocator(String type, Set<String> keys) {
        if (FILE.equals(type) || keys.contains(NODE_ID)) {
            return keys.equals(Set.of(NODE_ID));
        }
        return keys.contains(DATASOURCE_NAME) && keys.contains(TABLE_NAME) && TABLE_DETAIL_KEYS.containsAll(keys);
    }

    private static String locatorError() {
        return "对象类型与定位字段不匹配，请按工具说明选择定位方式。";
    }
}
