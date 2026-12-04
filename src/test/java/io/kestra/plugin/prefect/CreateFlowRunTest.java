package io.kestra.plugin.prefect;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Basic test for CreateFlowRun task.
 * Note: These tests require valid Prefect Cloud credentials to run.
 * For CI/CD, you may want to mock the HTTP responses or skip these tests.
 */
@KestraTest
class CreateFlowRunTest {
    private static final String DEPLOYMENT_ID = "test-deployment-id";
    private static final String UNREACHABLE_API_URL = "http://prefect.invalid:4200/api";
    private static final String PROXY_USERNAME = "proxy-user";
    private static final String PROXY_PASSWORD = "proxy-secret";
    private static final String PROXY_AUTHORIZATION = "Basic "
        + Base64.getEncoder().encodeToString((PROXY_USERNAME + ":" + PROXY_PASSWORD).getBytes(StandardCharsets.UTF_8));

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void testTaskBuild() {
        // Test that the task can be built with required parameters
        CreateFlowRun task = CreateFlowRun.builder()
            .accountId(Property.ofValue("test-account-id"))
            .workspaceId(Property.ofValue("test-workspace-id"))
            .deploymentId(Property.ofValue("test-deployment-id"))
            .apiKey(Property.ofValue("test-api-key"))
            .wait(Property.ofValue(false))
            .build();

        assertThat(task.getAccountId(), is(notNullValue()));
        assertThat(task.getWorkspaceId(), is(notNullValue()));
        assertThat(task.getDeploymentId(), is(notNullValue()));
        assertThat(task.getApiKey(), is(notNullValue()));
    }

    @Test
    void testTaskBuildWithParameters() {
        // Test that the task can be built with parameters
        Map<String, Object> params = Map.of(
            "param1", "value1",
            "param2", 42
        );

        CreateFlowRun task = CreateFlowRun.builder()
            .accountId(Property.ofValue("test-account-id"))
            .workspaceId(Property.ofValue("test-workspace-id"))
            .deploymentId(Property.ofValue("test-deployment-id"))
            .apiKey(Property.ofValue("test-api-key"))
            .parameters(params)
            .wait(Property.ofValue(true))
            .build();

        assertThat(task.getParameters(), is(notNullValue()));
        assertThat(task.getParameters().size(), is(2));
    }

    @Test
    void testConnectionBuilder() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());

        PrefectConnection connection = PrefectConnection.builder()
            .accountId(Property.ofValue("test-account-id"))
            .workspaceId(Property.ofValue("test-workspace-id"))
            .apiKey(Property.ofValue("test-api-key"))
            .build();

        assertThat(connection.getAccountId(), is(notNullValue()));
        assertThat(connection.getWorkspaceId(), is(notNullValue()));
        assertThat(connection.getApiKey(), is(notNullValue()));
    }

    @Test
    void killCancelsRunningFlowRunPromptlyAndIsIdempotent() throws Exception {
        String flowRunId = UUID.randomUUID().toString();
        AtomicInteger getRunsCounter = new AtomicInteger();
        List<String> setStateBodies = new CopyOnWriteArrayList<>();
        CountDownLatch setStateReceived = new CountDownLatch(1);
        CountDownLatch setStateCompleted = new CountDownLatch(1);
        HttpServer server = startStubServer(
            flowRunId, getRunsCounter, setStateBodies, "RUNNING", Duration.ZERO, setStateReceived, setStateCompleted);

        try {
            CreateFlowRun task = flowRunTask(server, Duration.ofSeconds(30));
            RunContext runContext = runContextFactory.of(Map.of());

            TaskRun taskRun = runAsync(task, runContext);

            waitUntilPollLoopObservedState(taskRun.thread());

            long start = System.nanoTime();
            task.kill();
            Exception thrown = taskRun.outcome().get(5, TimeUnit.SECONDS);
            long elapsedMs = Duration.ofNanos(System.nanoTime() - start).toMillis();

            assertThat("kill() should interrupt the poll loop instead of waiting out pollFrequency", elapsedMs, lessThan(30_000L));
            assertThat(thrown, is(notNullValue()));

            // The cancel HTTP call is dispatched asynchronously: wait for the stub to actually receive
            // it (and record its body) instead of racing on a fixed sleep.
            assertTrue(setStateReceived.await(5, TimeUnit.SECONDS));
            assertThat(setStateBodies, hasSize(1));
            assertThat(setStateBodies.get(0), containsString("CANCELLING"));

            // A second kill() must not issue a second cancel request.
            task.kill();
            assertThat(setStateBodies, hasSize(1));
        } finally {
            // Let the in-flight response finish before tearing down the server, so no connection is
            // dropped mid-response.
            setStateCompleted.await(5, TimeUnit.SECONDS);
            server.stop(0);
        }
    }

    @Test
    void stopCancelsPromptlyWithoutBlocking() throws Exception {
        String flowRunId = UUID.randomUUID().toString();
        AtomicInteger getRunsCounter = new AtomicInteger();
        List<String> setStateBodies = new CopyOnWriteArrayList<>();
        CountDownLatch setStateReceived = new CountDownLatch(1);
        CountDownLatch setStateCompleted = new CountDownLatch(1);
        // The set_state endpoint deliberately sleeps for several seconds before responding: if stop()
        // dispatched the cancel request synchronously, it would block for (close to) that same duration.
        Duration setStateDelay = Duration.ofSeconds(3);
        HttpServer server = startStubServer(
            flowRunId, getRunsCounter, setStateBodies, "RUNNING", setStateDelay, setStateReceived, setStateCompleted);

        try {
            CreateFlowRun task = flowRunTask(server, Duration.ofSeconds(30));
            RunContext runContext = runContextFactory.of(Map.of());

            TaskRun taskRun = runAsync(task, runContext);

            waitUntilPollLoopObservedState(taskRun.thread());

            long start = System.nanoTime();
            task.stop();
            long stopElapsedMs = Duration.ofNanos(System.nanoTime() - start).toMillis();

            assertThat(
                "stop() must return well before the slow set_state response, proving the cancel HTTP call is dispatched asynchronously",
                stopElapsedMs,
                lessThan(1_000L)
            );

            // The stub records the request body and counts down this latch the instant the request
            // lands, before its artificial response delay, so this doesn't wait out setStateDelay.
            assertTrue(setStateReceived.await(5, TimeUnit.SECONDS));
            assertThat(setStateBodies, hasSize(1));
            assertThat(setStateBodies.get(0), containsString("CANCELLING"));

            Exception thrown = taskRun.outcome().get(5, TimeUnit.SECONDS);
            assertThat(thrown, is(notNullValue()));
        } finally {
            // Let the in-flight (deliberately slow) response finish before tearing down the server, so
            // no connection is dropped mid-response.
            setStateCompleted.await(5, TimeUnit.SECONDS);
            server.stop(0);
        }
    }

    @Test
    void cancellingStateIsNotReportedAsTerminal() throws Exception {
        String flowRunId = UUID.randomUUID().toString();
        AtomicInteger getRunsCounter = new AtomicInteger();
        List<String> setStateBodies = new CopyOnWriteArrayList<>();
        HttpServer server = startStubServer(
            flowRunId, getRunsCounter, setStateBodies, "CANCELLING", Duration.ZERO,
            new CountDownLatch(1), new CountDownLatch(1));

        try {
            CreateFlowRun task = flowRunTask(server, Duration.ofMillis(100));
            RunContext runContext = runContextFactory.of(Map.of());

            TaskRun taskRun = runAsync(task, runContext);

            // If CANCELLING were (incorrectly) terminal, run() would already have completed successfully
            // after the first poll. Observing several polls with the task still running proves it keeps
            // waiting for a real terminal state instead.
            waitUntil(() -> getRunsCounter.get() >= 3, Duration.ofSeconds(5));
            assertThat(taskRun.outcome().isDone(), is(false));

            task.kill();
            Exception thrown = taskRun.outcome().get(5, TimeUnit.SECONDS);
            assertThat(thrown, is(notNullValue()));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void createAndPollGoThroughAuthenticatedProxy() throws Exception {
        var flowRunId = UUID.randomUUID().toString();
        var getRunsCounter = new AtomicInteger();
        var proxyServer = startStubServer(
            flowRunId, getRunsCounter, new CopyOnWriteArrayList<>(), "COMPLETED", Duration.ZERO,
            new CountDownLatch(1), new CountDownLatch(1), PROXY_AUTHORIZATION);

        try {
            var output = proxiedTask(proxyServer, PROXY_PASSWORD, Duration.ofMillis(100)).run(runContextFactory.of(Map.of()));

            assertThat(output.getFlowRunId(), is(flowRunId));
            assertThat(output.getState(), is("COMPLETED"));
            assertThat(getRunsCounter.get(), greaterThanOrEqualTo(1));
        } finally {
            proxyServer.stop(0);
        }
    }

    @Test
    void wrongProxyCredentialsFailWithoutLeakingThem() throws Exception {
        var proxyServer = startStubServer(
            UUID.randomUUID().toString(), new AtomicInteger(), new CopyOnWriteArrayList<>(), "COMPLETED", Duration.ZERO,
            new CountDownLatch(1), new CountDownLatch(1), PROXY_AUTHORIZATION);

        try {
            var task = proxiedTask(proxyServer, "wrong-password", Duration.ofMillis(100));
            var thrown = assertThrows(Exception.class, () -> task.run(runContextFactory.of(Map.of())));

            assertThat(thrown.getMessage(), containsString("407"));
            assertThat(thrown.getMessage(), not(containsString("wrong-password")));
        } finally {
            proxyServer.stop(0);
        }
    }

    @Test
    void proxyAddressWithDirectTypeFailsFast() {
        var task = CreateFlowRun.builder()
            .apiUrl(Property.ofValue(UNREACHABLE_API_URL))
            .deploymentId(Property.ofValue(DEPLOYMENT_ID))
            .proxy(ProxyConfiguration.builder()
                .address(Property.ofValue("127.0.0.1"))
                .port(Property.ofValue(3128))
                .build())
            .build();

        var thrown = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of(Map.of())));

        assertThat(thrown.getMessage(), containsString("proxy.type"));
    }

    @Test
    void proxyWithSocksTypeFailsFast() {
        var task = CreateFlowRun.builder()
            .apiUrl(Property.ofValue(UNREACHABLE_API_URL))
            .deploymentId(Property.ofValue(DEPLOYMENT_ID))
            .proxy(ProxyConfiguration.builder()
                .type(Property.ofValue(Proxy.Type.SOCKS))
                .address(Property.ofValue("127.0.0.1"))
                .port(Property.ofValue(1080))
                .build())
            .build();

        var thrown = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of(Map.of())));

        assertThat(thrown.getMessage(), containsString("SOCKS proxies are not supported"));
        assertThat(thrown.getMessage(), containsString("HTTP"));
    }

    @Test
    void proxyAddressWithoutPortFailsFast() {
        var task = CreateFlowRun.builder()
            .apiUrl(Property.ofValue(UNREACHABLE_API_URL))
            .deploymentId(Property.ofValue(DEPLOYMENT_ID))
            .proxy(ProxyConfiguration.builder()
                .type(Property.ofValue(Proxy.Type.HTTP))
                .address(Property.ofValue("127.0.0.1"))
                .build())
            .build();

        var thrown = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of(Map.of())));

        assertThat(thrown.getMessage(), containsString("`proxy.port`"));
    }

    @Test
    void unreachableProxyErrorNamesProxyWithoutCredentials() {
        var task = CreateFlowRun.builder()
            .apiUrl(Property.ofValue(UNREACHABLE_API_URL))
            .deploymentId(Property.ofValue(DEPLOYMENT_ID))
            .proxy(ProxyConfiguration.builder()
                .type(Property.ofValue(Proxy.Type.HTTP))
                .address(Property.ofValue("127.0.0.1"))
                .port(Property.ofValue(1))
                .username(Property.ofValue(PROXY_USERNAME))
                .password(Property.ofValue(PROXY_PASSWORD))
                .build())
            .build();

        var thrown = assertThrows(Exception.class, () -> task.run(runContextFactory.of(Map.of())));

        assertThat(thrown.getMessage(), containsString("through proxy 127.0.0.1:1"));
        assertThat(thrown.getMessage(), not(containsString("Prefect server is running")));
        assertThat(thrown.getMessage(), not(containsString(PROXY_USERNAME)));
        assertThat(thrown.getMessage(), not(containsString(PROXY_PASSWORD)));
    }

    @Test
    void killCancelsThroughProxyWithoutBlocking() throws Exception {
        var flowRunId = UUID.randomUUID().toString();
        var setStateBodies = new CopyOnWriteArrayList<String>();
        var setStateReceived = new CountDownLatch(1);
        var setStateCompleted = new CountDownLatch(1);
        var proxyServer = startStubServer(
            flowRunId, new AtomicInteger(), setStateBodies, "RUNNING", Duration.ofSeconds(2),
            setStateReceived, setStateCompleted, PROXY_AUTHORIZATION);

        try {
            var task = proxiedTask(proxyServer, PROXY_PASSWORD, Duration.ofSeconds(30));
            var taskRun = runAsync(task, runContextFactory.of(Map.of()));

            waitUntilPollLoopObservedState(taskRun.thread());

            var start = System.nanoTime();
            task.kill();
            var killElapsedMs = Duration.ofNanos(System.nanoTime() - start).toMillis();

            assertThat(killElapsedMs, lessThan(1_000L));
            assertTrue(setStateReceived.await(5, TimeUnit.SECONDS));
            assertThat(setStateBodies, hasSize(1));
            assertThat(setStateBodies.getFirst(), containsString("CANCELLING"));
            assertThat(taskRun.outcome().get(5, TimeUnit.SECONDS), is(notNullValue()));
        } finally {
            setStateCompleted.await(5, TimeUnit.SECONDS);
            proxyServer.stop(0);
        }
    }

    private CreateFlowRun proxiedTask(HttpServer proxyServer, String password, Duration pollFrequency) {
        return CreateFlowRun.builder()
            .apiUrl(Property.ofValue(UNREACHABLE_API_URL))
            .deploymentId(Property.ofValue(DEPLOYMENT_ID))
            .wait(Property.ofValue(true))
            .pollFrequency(pollFrequency)
            .proxy(ProxyConfiguration.builder()
                .type(Property.ofValue(Proxy.Type.HTTP))
                .address(Property.ofValue("127.0.0.1"))
                .port(Property.ofValue(proxyServer.getAddress().getPort()))
                .username(Property.ofValue(PROXY_USERNAME))
                .password(Property.ofValue(password))
                .build())
            .build();
    }

    @Test
    void emptyResponseBodyFailsWithClearMessage() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            exchange.getRequestBody().readAllBytes();
            exchange.sendResponseHeaders(204, -1);
            exchange.close();
        });
        server.start();

        try {
            var task = flowRunTask(server, Duration.ofMillis(100));
            var thrown = assertThrows(IOException.class, () -> task.run(runContextFactory.of(Map.of())));

            assertThat(thrown.getMessage(), containsString("empty response body (HTTP 204)"));
        } finally {
            server.stop(0);
        }
    }

    private CreateFlowRun flowRunTask(HttpServer server, Duration pollFrequency) {
        return CreateFlowRun.builder()
            .apiUrl(Property.ofValue("http://localhost:" + server.getAddress().getPort() + "/api"))
            .deploymentId(Property.ofValue(DEPLOYMENT_ID))
            .wait(Property.ofValue(true))
            .pollFrequency(pollFrequency)
            .build();
    }

    private record TaskRun(Thread thread, CompletableFuture<Exception> outcome) {
    }

    private static TaskRun runAsync(CreateFlowRun task, RunContext runContext) {
        CompletableFuture<Exception> outcome = new CompletableFuture<>();
        Thread runnerThread = new Thread(() -> {
            try {
                task.run(runContext);
                outcome.complete(null);
            } catch (Exception e) {
                outcome.complete(e);
            }
        });
        runnerThread.setDaemon(true);
        runnerThread.start();
        return new TaskRun(runnerThread, outcome);
    }

    /**
     * Waiting for the stub to merely receive the polling GET request is not enough: that only proves the
     * server got the request, not that the task's poll loop already parsed the response and recorded the
     * state. Once it has, the loop moves on to {@code cancelSignal.await(pollFrequency, ...)}, a *timed*
     * park distinguishable from the untimed park of an in-flight HTTP call, so this is the first point at
     * which killing/stopping the task is guaranteed to observe the polled state.
     */
    private static void waitUntilPollLoopObservedState(Thread runnerThread) throws InterruptedException {
        waitUntil(() -> runnerThread.getState() == Thread.State.TIMED_WAITING, Duration.ofSeconds(5));
    }

    private static HttpServer startStubServer(
        String flowRunId,
        AtomicInteger getRunsCounter,
        List<String> setStateBodies,
        String polledStateType,
        Duration setStateDelay,
        CountDownLatch setStateReceived,
        CountDownLatch setStateCompleted
    ) throws IOException {
        return startStubServer(flowRunId, getRunsCounter, setStateBodies, polledStateType, setStateDelay, setStateReceived, setStateCompleted, null);
    }

    /**
     * When {@code expectedProxyAuthorization} is set, the server behaves as an authenticating forward proxy: it
     * answers 407 until the matching {@code Proxy-Authorization} arrives, then serves the Prefect stubs itself.
     */
    private static HttpServer startStubServer(
        String flowRunId,
        AtomicInteger getRunsCounter,
        List<String> setStateBodies,
        String polledStateType,
        Duration setStateDelay,
        CountDownLatch setStateReceived,
        CountDownLatch setStateCompleted,
        String expectedProxyAuthorization
    ) throws IOException {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);

        server.createContext("/", exchange -> {
            if (expectedProxyAuthorization != null
                && !expectedProxyAuthorization.equals(exchange.getRequestHeaders().getFirst("Proxy-Authorization"))) {
                exchange.getRequestBody().readAllBytes();
                exchange.getResponseHeaders().add("Proxy-Authenticate", "Basic realm=\"x\"");
                exchange.sendResponseHeaders(407, -1);
                exchange.close();
                return;
            }

            var path = exchange.getRequestURI().getPath();
            if (path.equals("/api/deployments/" + DEPLOYMENT_ID + "/create_flow_run")) {
                exchange.getRequestBody().readAllBytes();
                sendJson(exchange, 200, "{\"id\":\"" + flowRunId + "\",\"state\":{\"type\":\"SCHEDULED\",\"name\":\"Scheduled\"}}");
            } else if (path.equals("/api/flow_runs/" + flowRunId + "/set_state")) {
                // Record the body and signal receipt immediately, before the artificial delay, so
                // tests can observe the request landed without waiting out the full delay.
                String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                setStateBodies.add(body);
                setStateReceived.countDown();
                if (!setStateDelay.isZero()) {
                    try {
                        Thread.sleep(setStateDelay.toMillis());
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                sendJson(exchange, 200, "{\"status\":\"ACCEPT\",\"state\":{\"type\":\"CANCELLING\",\"name\":\"Cancelling\"}}");
                setStateCompleted.countDown();
            } else if (path.equals("/api/flow_runs/" + flowRunId)) {
                getRunsCounter.incrementAndGet();
                sendJson(
                    exchange,
                    200,
                    "{\"id\":\"" + flowRunId + "\",\"state\":{\"type\":\"" + polledStateType + "\",\"name\":\"" + polledStateType + "\"}}"
                );
            } else {
                sendJson(exchange, 404, "{\"detail\":\"not found\"}");
            }
        });

        server.start();
        return server;
    }

    private static void sendJson(HttpExchange exchange, int statusCode, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(statusCode, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static void waitUntil(BooleanSupplier condition, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Condition not met within " + timeout);
            }
            Thread.sleep(50);
        }
    }
}
