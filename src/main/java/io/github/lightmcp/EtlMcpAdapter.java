package io.github.lightmcp;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferLimitException;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.BodyExtractors;
import org.springframework.web.reactive.function.BodyInserters;
import org.springframework.web.reactive.function.client.ClientRequest;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.ExchangeFunction;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;

/**
 * Serves the ETL lineage MCP endpoint and calls its fixed read-only REST interfaces.
 *
 * @author LightMcpServer contributors
 * @date 2026-12-11
 */
final class EtlMcpAdapter {
    private static final Logger LOGGER = LoggerFactory.getLogger(EtlMcpAdapter.class);
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();
    private static final String JSON_RPC_VERSION = "2.0";
    private static final String PROTOCOL_VERSION = "2025-11-25";
    private static final String PROTOCOL_VERSION_HEADER = "MCP-Protocol-Version";
    private static final String INITIALIZE = "initialize";
    private static final String BEARER_PREFIX = "Bearer ";
    private static final String AUTH_CHALLENGE = "Bearer realm=\"etl-lineage\"";
    private static final String ERROR_NO = "error_no";
    private static final String ERROR_INFO = "error_info";
    private static final String ERROR_CODE = "error_code";
    private static final String STATUS = "status";
    private static final String REQUEST_ID = "request_id";
    private static final String WARNINGS = "warnings";
    private static final int SUCCESS = 0;
    private static final int PARSE_ERROR = -32700;
    private static final int INVALID_REQUEST = -32600;
    private static final int METHOD_NOT_FOUND = -32601;
    private static final int INVALID_PARAMS = -32602;
    private static final int MAX_REQUEST_BYTES = 64 * 1024;
    private static final int MAX_ETL_BYTES = 1024 * 1024;
    private static final int MAX_MCP_BYTES = 4 * MAX_ETL_BYTES;
    private static final int MAX_CONCURRENT_REQUESTS = 16;
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration ETL_TIMEOUT = Duration.ofSeconds(15);
    private static final Set<String> SUPPORTED_VERSIONS = Set.of(PROTOCOL_VERSION, "2025-06-18");
    private static final Set<String> ETL_STATUSES = Set.of("OK", "EMPTY", "PARTIAL");
    private static final Pattern TOKEN = Pattern.compile("[A-Za-z0-9._~+/-]{1,4096}={0,4}");
    private static final byte[] EMPTY_BODY = new byte[0];
    private static final Map<String, String> ETL_ERRORS = Map.of(
            "INVALID_ARGUMENT", "ETL 接口拒绝了查询条件，请按工具字段说明核对。",
            "OBJECT_NOT_FOUND", "在当前授权范围内未找到对象。",
            "AMBIGUOUS_OBJECT", "命中多个对象，请先查询候选并补充定位条件。",
            "FORBIDDEN", "当前身份没有所需 ETL 查询权限。",
            "SOURCE_UNAVAILABLE", "ETL 查询来源暂不可用。");

    private final EtlMcpTools tools = new EtlMcpTools(JSON);
    private final Semaphore slots = new Semaphore(MAX_CONCURRENT_REQUESTS);
    private final String base;
    private final byte[] clientCredential;
    private final ExchangeFunction upstream;

    /**
     * Sets up the MCP handler with the configured ETL address and client authentication.
     *
     * @param baseUri ETL HTTP API base address
     * @param authRequired whether the client must present a bearer token
     * @param clientToken raw token configured for clients of this MCP endpoint
     * @param upstream HTTP exchange used for ETL REST calls
     */
    EtlMcpAdapter(URI baseUri, boolean authRequired, String clientToken, ExchangeFunction upstream) {
        String url = baseUri.toASCIIString();
        this.base = url.replaceFirst("/+$", "");
        this.upstream = upstream;
        if (authRequired && (clientToken == null || !TOKEN.matcher(clientToken).matches())) {
            throw new IllegalArgumentException("MCP_ETL_TOKEN must contain a valid raw bearer token when authentication is required");
        }
        this.clientCredential = authRequired
                ? clientToken.getBytes(StandardCharsets.US_ASCII)
                : null;
    }

    /**
     * Authenticates and handles a Streamable HTTP request.
     *
     * @param request incoming request for the ETL MCP route
     * @return HTTP response containing the MCP result
     */
    Mono<ServerResponse> handle(ServerRequest request) {
        HttpHeaders headers = request.headers().asHttpHeaders();
        if (!authorized(headers)) {
            return ServerResponse.status(HttpStatus.UNAUTHORIZED)
                    .header(HttpHeaders.WWW_AUTHENTICATE, AUTH_CHALLENGE).build();
        }
        if (!HttpMethod.POST.equals(request.method())) {
            return ServerResponse.status(HttpStatus.METHOD_NOT_ALLOWED).allow(HttpMethod.POST).build();
        }
        if (request.headers().contentType().filter(MediaType.APPLICATION_JSON::includes).isEmpty()) {
            return ServerResponse.status(HttpStatus.UNSUPPORTED_MEDIA_TYPE).build();
        }
        if (request.headers().contentLength().orElse(0) > MAX_REQUEST_BYTES) {
            return oversizedRequest();
        }
        return Mono.defer(() -> {
            if (!slots.tryAcquire()) {
                return ServerResponse.status(HttpStatus.SERVICE_UNAVAILABLE).build();
            }
            return bytes(request.body(BodyExtractors.toDataBuffers()), MAX_REQUEST_BYTES)
                    .timeout(REQUEST_TIMEOUT)
                    .flatMap(body -> handleMessage(headers, body))
                    .onErrorResume(DataBufferLimitException.class, error -> oversizedRequest())
                    .onErrorResume(TimeoutException.class, error -> ServerResponse.status(HttpStatus.REQUEST_TIMEOUT).build())
                    .doFinally(signal -> slots.release());
        });
    }

    private boolean authorized(HttpHeaders headers) {
        if (clientCredential == null) {
            return true;
        }
        List<String> values = headers.getOrEmpty(HttpHeaders.AUTHORIZATION);
        if (values.size() != 1) {
            return false;
        }
        String value = values.get(0);
        if (!value.regionMatches(true, 0, BEARER_PREFIX, 0, BEARER_PREFIX.length())) {
            return false;
        }
        String token = value.substring(BEARER_PREFIX.length());
        return TOKEN.matcher(token).matches()
                && MessageDigest.isEqual(clientCredential, token.getBytes(StandardCharsets.US_ASCII));
    }

    private Mono<ServerResponse> handleMessage(HttpHeaders headers, byte[] body) {
        JsonNode message;
        try {
            message = JSON.readTree(body);
        } catch (JacksonException failure) {
            return respond(HttpStatus.BAD_REQUEST, rpcError(null, PARSE_ERROR, "Parse error"));
        }
        if (message == null || message.isMissingNode()) {
            return respond(HttpStatus.BAD_REQUEST, rpcError(null, PARSE_ERROR, "Parse error"));
        }
        JsonNode methodNode = message.path("method");
        if (!message.isObject() || !JSON_RPC_VERSION.equals(message.path("jsonrpc").asString(""))
                || !methodNode.isString()) {
            return respond(HttpStatus.BAD_REQUEST, rpcError(null, INVALID_REQUEST, "Invalid Request"));
        }
        String method = methodNode.stringValue();
        if (!INITIALIZE.equals(method) && !validProtocolVersion(headers)) {
            return respond(HttpStatus.BAD_REQUEST, rpcError(null, INVALID_REQUEST, "Unsupported MCP protocol version"));
        }
        JsonNode id = message.get("id");
        if (id == null) {
            return ServerResponse.accepted().build();
        }
        if (!id.isString() && !validNumericId(id)) {
            return respond(HttpStatus.BAD_REQUEST, rpcError(null, INVALID_REQUEST, "Invalid request id"));
        }
        JsonNode params = message.has("params") ? message.path("params") : JSON.createObjectNode();
        return dispatch(id, method, params).flatMap(reply -> respond(HttpStatus.OK, reply));
    }

    private static boolean validProtocolVersion(HttpHeaders headers) {
        List<String> versions = headers.getOrEmpty(PROTOCOL_VERSION_HEADER);
        return versions.isEmpty() || (versions.size() == 1 && SUPPORTED_VERSIONS.contains(versions.get(0)));
    }

    private static boolean validNumericId(JsonNode id) {
        return id.isIntegralNumber() || (id.isNumber() && Double.isFinite(id.doubleValue()));
    }

    private Mono<JsonNode> dispatch(JsonNode id, String method, JsonNode params) {
        if (!params.isObject()) {
            return Mono.just(rpcError(id, INVALID_PARAMS, "Invalid params"));
        }
        return switch (method) {
            case INITIALIZE -> Mono.just(initialize(id, params));
            case "ping" -> Mono.just(rpcResult(id, JSON.createObjectNode()));
            case "tools/list" -> Mono.just(rpcResult(id, JSON.createObjectNode().set("tools", tools.definitions())));
            case "tools/call" -> callTool(id, params);
            default -> Mono.just(rpcError(id, METHOD_NOT_FOUND, "Method not found"));
        };
    }

    private static JsonNode initialize(JsonNode id, JsonNode params) {
        JsonNode versionNode = params.path("protocolVersion");
        if (!versionNode.isString() || !params.path("capabilities").isObject() || !params.path("clientInfo").isObject()) {
            return rpcError(id, INVALID_PARAMS, "Invalid initialize params");
        }
        String version = versionNode.stringValue();
        ObjectNode result = JSON.createObjectNode()
                .put("protocolVersion", SUPPORTED_VERSIONS.contains(version) ? version : PROTOCOL_VERSION);
        result.putObject("capabilities").putObject("tools").put("listChanged", false);
        result.putObject("serverInfo").put("name", "etl-lineage").put("version", "1.0.0");
        return rpcResult(id, result);
    }

    private Mono<JsonNode> callTool(JsonNode id, JsonNode params) {
        String name = params.path("name").asString("");
        if (!tools.contains(name)) {
            return Mono.just(rpcError(id, INVALID_PARAMS, "Unknown tool"));
        }
        JsonNode arguments = params.has("arguments") ? params.path("arguments") : JSON.createObjectNode();
        String error = tools.validationError(name, arguments);
        if (error != null) {
            return Mono.just(rpcResult(id, toolError(error)));
        }

        ClientRequest call = ClientRequest.create(HttpMethod.POST, URI.create(base + "/" + name))
                .header(HttpHeaders.ACCEPT, MediaType.APPLICATION_JSON_VALUE)
                .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                .body(BodyInserters.fromValue(JSON.writeValueAsBytes(arguments)))
                .build();
        long started = System.nanoTime();
        return upstream.exchange(call)
                .flatMap(EtlMcpAdapter::parseEtlResponse)
                .timeout(ETL_TIMEOUT)
                .<JsonNode>map(result -> {
                    LOGGER.info("ETL MCP tool {} completed in {} ms", name, elapsedMillis(started));
                    ObjectNode toolResult = JSON.createObjectNode().set("structuredContent", result);
                    toolResult.putArray("content").add(textContent(JSON.writeValueAsString(result)));
                    return rpcResult(id, toolResult);
                })
                .onErrorResume(failure -> {
                    LOGGER.warn("ETL MCP tool {} failed in {} ms ({})", name, elapsedMillis(started),
                            failure.getClass().getSimpleName());
                    return Mono.just(rpcResult(id, toolError(safeToolError(failure))));
                });
    }

    private static Mono<JsonNode> parseEtlResponse(ClientResponse response) {
        if (!response.statusCode().is2xxSuccessful()) {
            String message = HttpStatus.UNAUTHORIZED.equals(response.statusCode())
                    || HttpStatus.FORBIDDEN.equals(response.statusCode())
                    ? "ETL 拒绝了当前身份的访问。"
                    : "ETL HTTP 请求未成功，状态码 " + response.statusCode().value() + "。";
            return response.releaseBody().then(Mono.error(new ToolFailure(message)));
        }
        return bytes(response.body(BodyExtractors.toDataBuffers()), MAX_ETL_BYTES)
                .map(body -> validateEtlResult(JSON.readTree(body)));
    }

    private static JsonNode validateEtlResult(JsonNode result) {
        JsonNode error = result.path(ERROR_NO);
        if (!result.isObject() || !error.isIntegralNumber()) {
            throw new ToolFailure("ETL 返回了无法识别的应答。");
        }
        if (!error.canConvertToInt() || error.intValue() != SUCCESS) {
            throw new ToolFailure(ETL_ERRORS.getOrDefault(result.path(ERROR_CODE).asString(""),
                    "ETL 未能完成查询，请核对权限和查询条件。"));
        }
        if (!ETL_STATUSES.contains(result.path(STATUS).asString("")) || !result.path("data").isObject()
                || !optionalString(result.path(ERROR_INFO)) || !optionalString(result.path(ERROR_CODE))
                || !optionalString(result.path(REQUEST_ID)) || (result.has(WARNINGS) && !result.path(WARNINGS).isArray())) {
            throw new ToolFailure("ETL 应答缺少预期状态或结果字段。");
        }
        return result;
    }

    private static boolean optionalString(JsonNode field) {
        return field.isMissingNode() || field.isNull() || field.isString();
    }

    private static String safeToolError(Throwable failure) {
        if (failure instanceof ToolFailure) {
            return failure.getMessage();
        }
        if (failure instanceof DataBufferLimitException) {
            return "ETL 响应超过上限，请缩小查询范围。";
        }
        if (failure instanceof TimeoutException) {
            return "ETL 查询超时，请缩小查询范围后重试。";
        }
        return "ETL 响应暂不可用或不是有效 JSON。";
    }

    private static long elapsedMillis(long started) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
    }

    private static Mono<byte[]> bytes(Flux<DataBuffer> chunks, int maximum) {
        return DataBufferUtils.join(chunks, maximum)
                .map(buffer -> {
                    try {
                        byte[] body = new byte[buffer.readableByteCount()];
                        buffer.read(body);
                        return body;
                    } finally {
                        DataBufferUtils.release(buffer);
                    }
                })
                .defaultIfEmpty(EMPTY_BODY);
    }

    private static Mono<ServerResponse> oversizedRequest() {
        return respond(HttpStatus.valueOf(413), rpcError(null, INVALID_REQUEST, "Request exceeds size limit"));
    }

    private static Mono<ServerResponse> respond(HttpStatus status, JsonNode reply) {
        byte[] body = JSON.writeValueAsBytes(reply);
        if (body.length > MAX_MCP_BYTES) {
            body = JSON.writeValueAsBytes(rpcResult(reply.path("id"), toolError("响应超过上限，请缩小查询范围。")));
        }
        return ServerResponse.status(status).contentType(MediaType.APPLICATION_JSON).bodyValue(body);
    }

    private static ObjectNode rpcResult(JsonNode id, JsonNode result) {
        return rpcEnvelope(id).set("result", result);
    }

    private static ObjectNode rpcError(JsonNode id, int code, String message) {
        ObjectNode envelope = rpcEnvelope(id);
        envelope.putObject("error").put("code", code).put("message", message);
        return envelope;
    }

    private static ObjectNode rpcEnvelope(JsonNode id) {
        return JSON.createObjectNode().put("jsonrpc", JSON_RPC_VERSION).set("id", id);
    }

    private static ObjectNode toolError(String message) {
        ObjectNode result = JSON.createObjectNode().put("isError", true);
        result.putArray("content").add(textContent(message));
        return result;
    }

    private static ObjectNode textContent(String text) {
        return JSON.createObjectNode().put("type", "text").put("text", text);
    }

    private static final class ToolFailure extends RuntimeException {
        private ToolFailure(String message) {
            super(message);
        }
    }
}
