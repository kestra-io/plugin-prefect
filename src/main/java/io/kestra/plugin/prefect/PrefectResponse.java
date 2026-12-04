package io.kestra.plugin.prefect;

import java.io.IOException;
import java.util.Map;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.kestra.core.http.HttpResponse;
import io.kestra.core.serializers.JacksonMapper;

public class PrefectResponse {
    private static final ObjectMapper OBJECT_MAPPER = JacksonMapper.ofJson();

    public static void checkError(HttpResponse<String> response) throws IOException {
        var statusCode = response.getStatus().getCode();

        if (statusCode == 407) {
            throw new IOException(
                "The proxy rejected the request (HTTP 407 Proxy Authentication Required). "
                    + "Check the proxy `username` and `password`, and that the proxy `type` is `HTTP`."
            );
        }

        if (statusCode >= 400) {
            var errorMessage = "Prefect API error (HTTP " + statusCode + "): " + response.getBody();
            try {
                Map<String, Object> errorBody = OBJECT_MAPPER.readValue(response.getBody(), Map.class);
                if (errorBody.containsKey("detail")) {
                    errorMessage = "Prefect API error (HTTP " + statusCode + "): " + errorBody.get("detail");
                } else if (errorBody.containsKey("message")) {
                    errorMessage = "Prefect API error (HTTP " + statusCode + "): " + errorBody.get("message");
                }
            } catch (Exception ignored) {
                // If we can't parse the error response, use the default message
            }
            throw new IOException(errorMessage);
        }
    }

    public static <T> T parseResponse(HttpResponse<String> response, Class<T> clazz) throws IOException {
        return OBJECT_MAPPER.readValue(requireBody(response), clazz);
    }

    public static Map<String, Object> parseResponseAsMap(HttpResponse<String> response) throws IOException {
        return OBJECT_MAPPER.readValue(requireBody(response), Map.class);
    }

    private static String requireBody(HttpResponse<String> response) throws IOException {
        checkError(response);
        var body = response.getBody();
        if (body == null || body.isBlank()) {
            throw new IOException("Prefect API returned an empty response body (HTTP " + response.getStatus().getCode() + ").");
        }
        return body;
    }
}
