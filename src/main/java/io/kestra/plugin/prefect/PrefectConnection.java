package io.kestra.plugin.prefect;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.HttpRequest;
import io.kestra.core.http.client.HttpClient;
import io.kestra.core.http.client.configurations.HttpConfiguration;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.http.client.configurations.TimeoutConfiguration;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.models.annotations.PluginProperty;
import lombok.*;

import java.net.URI;

@Builder
@Getter
@AllArgsConstructor
@NoArgsConstructor
public class PrefectConnection {
    private static final String PREFECT_CLOUD_API_BASE_URL = "https://api.prefect.cloud/api";

    @Builder.Default
    private Property<String> apiUrl = Property.ofValue(PREFECT_CLOUD_API_BASE_URL);

    @PluginProperty(secret = true)
    private Property<String> apiKey;

    // Optional: only required for Prefect Cloud
    private Property<String> accountId;

    // Optional: only required for Prefect Cloud
    private Property<String> workspaceId;

    private ProxyConfiguration proxy;

    public HttpRequest request(RunContext runContext, String method, String path, Object body) throws IllegalVariableEvaluationException {
        String rApiUrl = runContext.render(apiUrl).as(String.class).orElseThrow();

        // Build URL - for Prefect Cloud, include account and workspace in path
        // For self-hosted, use the API URL directly
        String url;
        if (accountId != null && workspaceId != null) {
            // Prefect Cloud mode
            String rAccountId = runContext.render(accountId).as(String.class).orElseThrow();
            String rWorkspaceId = runContext.render(workspaceId).as(String.class).orElseThrow();
            url = rApiUrl +
                "/accounts/" + rAccountId +
                "/workspaces/" + rWorkspaceId +
                path;
        } else {
            // Self-hosted mode
            url = rApiUrl + path;
        }

        var builder = HttpRequest.builder()
            .uri(URI.create(url))
            .method(method)
            .addHeader("Accept", "application/json");

        // The JSON request body sets its own Content-Type
        if (body != null) {
            builder.body(HttpRequest.JsonRequestBody.builder().content(body).build());
        }

        // Add Authorization header only if API key is provided
        // - Prefect Cloud: Use Bearer token authentication
        // - Self-hosted: Use Basic authentication (base64-encoded "admin:pass")
        if (apiKey != null) {
            String rApiKey = runContext.render(apiKey).as(String.class).orElse(null);
            if (rApiKey != null && !rApiKey.isEmpty()) {
                if (isCloud()) {
                    // Prefect Cloud uses Bearer token
                    builder.addHeader("Authorization", "Bearer " + rApiKey);
                } else {
                    // Self-hosted Prefect uses Basic authentication
                    // apiKey should contain base64-encoded "admin:pass"
                    // If it doesn't start with "Basic ", prepend it
                    if (rApiKey.startsWith("Basic ")) {
                        builder.addHeader("Authorization", rApiKey);
                    } else {
                        builder.addHeader("Authorization", "Basic " + rApiKey);
                    }
                }
            }
        }

        return builder.build();
    }

    public boolean isCloud() {
        return accountId != null && workspaceId != null;
    }

    /**
     * Failed responses are returned instead of thrown so that {@link PrefectResponse} keeps owning the error messages.
     */
    public HttpClient httpClient(RunContext runContext, TimeoutConfiguration timeout) throws IllegalVariableEvaluationException {
        var configuration = HttpConfiguration.builder()
            .proxy(proxy)
            .timeout(timeout)
            .allowFailed(Property.ofValue(true))
            .build();

        return new HttpClient(runContext, configuration);
    }
}
