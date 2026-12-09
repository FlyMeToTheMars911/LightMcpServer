package io.github.lightmcp;

import io.modelcontextprotocol.server.transport.DefaultServerTransportSecurityValidator;
import io.modelcontextprotocol.server.transport.HeaderAccessor;
import io.modelcontextprotocol.server.transport.ServerHttpHeaderValidator;
import io.modelcontextprotocol.server.transport.ServerTransportSecurityException;
import io.netty.channel.ChannelOption;
import io.netty.channel.ConnectTimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.reactive.function.BodyExtractors;
import org.springframework.web.reactive.function.BodyInserters;
import org.springframework.web.reactive.function.client.ClientRequest;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.ExchangeFunction;
import org.springframework.web.reactive.function.client.ExchangeFunctions;
import org.springframework.web.reactive.function.client.WebClientRequestException;
import org.springframework.web.reactive.function.server.RequestPredicates;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.HttpClient;

import java.io.IOException;
import java.io.Reader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Forwards Streamable HTTP requests to configured MCP endpoints.
 *
 * @author LightMcpServer contributors
 * @since 2026-12-09
 */
@SpringBootApplication(proxyBeanMethods = false)
public class LightMcpServer {
    private static final Logger LOGGER = LoggerFactory.getLogger(LightMcpServer.class);
    private static final Set<HttpMethod> METHODS = Set.of(HttpMethod.GET, HttpMethod.POST, HttpMethod.DELETE);
    private static final Set<String> HTTP_SCHEMES = Set.of("http", "https");
    private static final Set<String> HOP_HEADERS = Set.of(
            "connection", "expect", "host", "http2-settings", "keep-alive", "proxy-authenticate",
            "proxy-authorization", "proxy-connection", "te", "trailer", "transfer-encoding", "upgrade");
    private static final String SSE_CONTENT_TYPE = MediaType.TEXT_EVENT_STREAM_VALUE;
    private static final byte[] EMPTY_BUFFER = new byte[0];
    private static final int MAX_ORIGIN_HEADERS = 1;
    private static final int MAX_PORT = 65535;
    private static final int MIN_POSITIVE_VALUE = 1;
    private static final int INVALID_TARGET_PORT = 0;
    private static final String ROUTES_PROPERTY = "MCP_ROUTES_FILE";

    public static void main(String[] args) {
        WebServerApplicationContext context = (WebServerApplicationContext) SpringApplication.run(LightMcpServer.class, args);
        LOGGER.info("LightMcpServer listening on {}:{}", context.getEnvironment().getRequiredProperty("server.address"),
                context.getWebServer().getPort());
    }

    /**
     * Supplies the route that Spring AI's Streamable HTTP auto-configuration would otherwise create.
     *
     * @param environment application settings
     * @return transparent MCP endpoint router
     * @throws IOException if the route file cannot be read
     */
    @Bean("webFluxStreamableServerRouterFunction")
    RouterFunction<ServerResponse> proxyRouter(Environment environment) throws IOException {
        String routesFile = environment.getRequiredProperty(ROUTES_PROPERTY);
        if (routesFile.isBlank()) {
            throw new IllegalArgumentException(ROUTES_PROPERTY + " is required");
        }
        Map<String, URI> routes = loadRoutes(Path.of(routesFile));
        int connectTimeoutMs = positiveInt(environment, "MCP_CONNECT_TIMEOUT_MS", 5000);
        Duration headerTimeout = Duration.ofMillis(positiveInt(environment, "MCP_HEADER_TIMEOUT_MS", 30000));
        Semaphore slots = new Semaphore(positiveInt(environment, "MCP_MAX_CONCURRENT_REQUESTS", 64));
        HttpClient httpClient = HttpClient.create()
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, connectTimeoutMs)
                .disableRetry(true)
                .followRedirect(false)
                .compress(false);
        ExchangeFunction upstream = ExchangeFunctions.create(new ReactorClientHttpConnector(httpClient));
        ServerHttpHeaderValidator validator = DefaultServerTransportSecurityValidator.builder()
                .allowedOrigins(readOrigins(environment))
                .build();

        LOGGER.info("Loaded {} MCP route(s)", routes.size());
        return RouterFunctions.route(RequestPredicates.all(),
                request -> handle(request, routes, validator, upstream, headerTimeout, slots));
    }

    private static Mono<ServerResponse> handle(ServerRequest request, Map<String, URI> routes,
            ServerHttpHeaderValidator validator, ExchangeFunction upstream, Duration headerTimeout, Semaphore slots) {
        String path = request.uri().getRawPath();
        URI target = routes.get(path);
        if (target == null) {
            return reply(HttpStatus.NOT_FOUND, "Unknown MCP route");
        }

        HttpHeaders requestHeaders = request.headers().asHttpHeaders();
        List<String> origins = requestHeaders.getOrEmpty(HttpHeaders.ORIGIN);
        if (origins.size() > MAX_ORIGIN_HEADERS || (!origins.isEmpty() && origins.get(0).isBlank())) {
            return reply(HttpStatus.FORBIDDEN, "Invalid Origin header");
        }
        try {
            validator.validate(new HeaderAccessor() {
                @Override
                public List<String> getHeader(String name) {
                    return requestHeaders.getOrEmpty(name);
                }

                @Override
                public List<String> getHeaderNames() {
                    return List.copyOf(requestHeaders.headerNames());
                }
            });
        } catch (ServerTransportSecurityException e) {
            return ServerResponse.status(e.getStatusCode()).contentType(MediaType.TEXT_PLAIN).bodyValue(e.getMessage());
        }

        if (!METHODS.contains(request.method())) {
            return ServerResponse.status(HttpStatus.METHOD_NOT_ALLOWED)
                    .allow(HttpMethod.GET, HttpMethod.POST, HttpMethod.DELETE)
                    .contentType(MediaType.TEXT_PLAIN).bodyValue("Method not allowed");
        }

        ClientRequest outbound = ClientRequest.create(request.method(), appendQuery(target, request.uri().getRawQuery()))
                .headers(headers -> copyHeaders(requestHeaders, headers))
                .body(BodyInserters.fromDataBuffers(request.body(BodyExtractors.toDataBuffers())))
                .build();
        return ServerResponse.ok().build((exchange, context) ->
                Mono.defer(() -> forward(exchange.getResponse(), outbound, path, upstream, headerTimeout, slots)));
    }

    private static Mono<Void> forward(ServerHttpResponse downstream, ClientRequest outbound, String path,
            ExchangeFunction upstream, Duration headerTimeout, Semaphore slots) {
        if (!slots.tryAcquire()) {
            return writeError(downstream, HttpStatus.SERVICE_UNAVAILABLE, "Service busy");
        }

        long started = System.nanoTime();
        return upstream.exchange(outbound)
                .timeout(headerTimeout)
                .flatMap(response -> {
                    LOGGER.info("{} {} returned upstream status {} in {} ms", outbound.method(), path,
                            response.statusCode().value(), TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
                    return relayResponse(downstream, response);
                })
                .onErrorResume(error -> {
                    if (downstream.isCommitted()) {
                        LOGGER.debug("MCP response stream closed on {} {} ({})", outbound.method(), path,
                                error.getClass().getSimpleName());
                        return Mono.error(error);
                    }
                    LOGGER.warn("MCP upstream failed on {} {} ({})", outbound.method(), path,
                            error.getClass().getSimpleName());
                    if (error instanceof TimeoutException
                            || (error instanceof WebClientRequestException && error.getCause() instanceof ConnectTimeoutException)) {
                        return writeError(downstream, HttpStatus.GATEWAY_TIMEOUT, "Upstream timed out");
                    }
                    return writeError(downstream, HttpStatus.BAD_GATEWAY, "Upstream unavailable");
                })
                .doFinally(signal -> slots.release());
    }

    private static Mono<Void> relayResponse(ServerHttpResponse downstream, ClientResponse upstream) {
        HttpHeaders upstreamHeaders = upstream.headers().asHttpHeaders();
        downstream.setStatusCode(upstream.statusCode());
        copyHeaders(upstreamHeaders, downstream.getHeaders());
        Flux<DataBuffer> body = upstream.body(BodyExtractors.toDataBuffers());
        String contentType = upstreamHeaders.getFirst(HttpHeaders.CONTENT_TYPE);
        if (contentType != null && contentType.regionMatches(true, 0, SSE_CONTENT_TYPE, 0, SSE_CONTENT_TYPE.length())) {
            Mono<DataBuffer> flushHeaders = Mono.fromSupplier(() -> downstream.bufferFactory().wrap(EMPTY_BUFFER));
            return downstream.writeAndFlushWith(body.map(Mono::just).startWith(flushHeaders));
        }
        return downstream.writeWith(body);
    }

    private static void copyHeaders(HttpHeaders source, HttpHeaders destination) {
        Set<String> excluded = new HashSet<>(HOP_HEADERS);
        for (String value : source.getOrEmpty(HttpHeaders.CONNECTION)) {
            for (String token : value.split(",")) {
                excluded.add(token.trim().toLowerCase(Locale.ROOT));
            }
        }
        source.forEach((name, values) -> {
            if (!excluded.contains(name.toLowerCase(Locale.ROOT))) {
                destination.addAll(name, values);
            }
        });
    }

    private static URI appendQuery(URI target, String rawQuery) {
        if (rawQuery == null) {
            return target;
        }
        String separator = target.getRawQuery() == null ? "?" : "&";
        return URI.create(target.toASCIIString() + separator + rawQuery);
    }

    private static Mono<ServerResponse> reply(HttpStatus status, String message) {
        return ServerResponse.status(status).contentType(MediaType.TEXT_PLAIN).bodyValue(message);
    }

    private static Mono<Void> writeError(ServerHttpResponse response, HttpStatus status, String message) {
        byte[] body = message.getBytes(StandardCharsets.UTF_8);
        response.setStatusCode(status);
        response.getHeaders().clear();
        response.getHeaders().setContentType(new MediaType(MediaType.TEXT_PLAIN, StandardCharsets.UTF_8));
        response.getHeaders().setContentLength(body.length);
        return response.writeWith(Mono.fromSupplier(() -> response.bufferFactory().wrap(body)));
    }

    private static int positiveInt(Environment environment, String key, int defaultValue) {
        Integer value = environment.getProperty(key, Integer.class, defaultValue);
        if (value < MIN_POSITIVE_VALUE) {
            throw new IllegalArgumentException(key + " must be a positive integer");
        }
        return value;
    }

    private static List<String> readOrigins(Environment environment) {
        List<String> origins = Arrays.stream(environment.getProperty("MCP_ALLOWED_ORIGINS", "").split(","))
                .map(String::trim).filter(origin -> !origin.isEmpty()).toList();
        if (origins.stream().anyMatch(origin -> origin.contains("*"))) {
            throw new IllegalArgumentException("MCP_ALLOWED_ORIGINS requires exact origins");
        }
        return origins;
    }

    private static Map<String, URI> loadRoutes(Path file) throws IOException {
        Properties properties = new Properties();
        try (Reader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            properties.load(reader);
        }
        if (properties.isEmpty()) {
            throw new IllegalArgumentException(ROUTES_PROPERTY + " must define at least one route");
        }
        Map<String, URI> routes = new HashMap<>();
        for (String path : properties.stringPropertyNames()) {
            URI route = URI.create(path);
            if (!path.startsWith("/") || !path.equals(route.getRawPath())) {
                throw new IllegalArgumentException("Invalid MCP route path: " + path);
            }
            try {
                URI target = URI.create(properties.getProperty(path).trim());
                String scheme = target.getScheme();
                if (scheme == null || !HTTP_SCHEMES.contains(scheme.toLowerCase(Locale.ROOT))
                        || target.getHost() == null || target.getRawUserInfo() != null || target.getRawFragment() != null
                        || target.getPort() == INVALID_TARGET_PORT || target.getPort() > MAX_PORT) {
                    throw new IllegalArgumentException();
                }
                routes.put(path, target);
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("Expected an absolute HTTP(S) URL for route " + path);
            }
        }
        return Map.copyOf(routes);
    }
}
