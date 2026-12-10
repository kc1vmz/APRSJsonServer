/*
 *
 * APRS JSON Client
 * Copyright (c) 2026 John Rokicki KC1VMZ
 *
 * This program is free software: you can redistribute it and/or modify it under the terms of the GNU General Public
 * License as published by the Free Software Foundation, either version 3 of the License, or (at your option) any later
 * version.
 *
 * This program is distributed in the hope that it will be useful, but WITHOUT ANY WARRANTY; without even the implied
 * warranty of MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License along with this program. If not, see
 * https://www.gnu.org/licenses/.
 *
 * https://www.kc1vmz.com
 */

package com.kc1vmz.aprsjson.client;

import com.fasterxml.jackson.databind.JsonNode;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Map;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.HttpStatus;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/client/tx")
final class TransmitController {
    private final WebClient web;

    TransmitController(WebClient.Builder builder) {
        web = builder.build();
    }

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    Mono<ResponseEntity<JsonNode>> send(@RequestBody Submission input) {
        validateCredentials(input);
        if (input.packet() == null || input.packet().isEmpty() || input.packet().length() > 4096)
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Enter a packet of up to 4096 characters");
        var body = Map.of("protocol", "lora-aprs-json", "protocol_version", "1", "schema_version", "1.0",
                "event", "tx_request", "request_id", input.requestId(), "connection_id", input.connectionId(),
                "packet", Map.of("tnc2", input.packet(), "raw_tnc2_base64",
                        Base64.getEncoder().encodeToString(input.packet().getBytes(StandardCharsets.UTF_8))),
                "options", Map.of("append_rxt", false, "priority", "normal"));
        return exchange(web.post().uri(endpoint(input.server(), "/api/v1/aprs/tx"))
                .headers(headers -> headers.setBearerAuth(input.token())).contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body));
    }

    @PostMapping(value = "/status", consumes = MediaType.APPLICATION_JSON_VALUE)
    Mono<ResponseEntity<JsonNode>> status(@RequestBody Submission input) {
        validateCredentials(input);
        if (input.requestId() == null || !input.requestId().matches("[A-Za-z0-9-]{1,128}"))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid request ID");
        return exchange(web.get().uri(endpoint(input.server(), "/api/v1/aprs/tx/" + input.requestId()))
                .headers(headers -> headers.setBearerAuth(input.token())));
    }

    private Mono<ResponseEntity<JsonNode>> exchange(WebClient.RequestHeadersSpec<?> request) {
        return request.exchangeToMono(response -> response.bodyToMono(JsonNode.class)
                .map(body -> ResponseEntity.status(response.statusCode()).body(body)))
                .timeout(Duration.ofSeconds(10))
                .onErrorMap(error -> new ResponseStatusException(HttpStatus.BAD_GATEWAY,
                        "TX request failed. Check status before retrying with the same request ID."));
    }

    private static void validateCredentials(Submission input) {
        if (input.token() == null || !input.token().matches("[A-Za-z0-9_-]{43}"))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Enter the server-issued TX token in Configuration");
        if (input.requestId() == null || !input.requestId().matches("[A-Za-z0-9-]{1,128}"))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid request ID");
        if (input.connectionId() == null || input.connectionId().isBlank())
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Select a connection");
    }

    private static URI endpoint(String server, String path) {
        if (server == null) throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Server URL required");
        URI uri = URI.create(server);
        if (uri.getHost() == null || uri.getUserInfo() != null
                || !("http".equals(uri.getScheme()) || "https".equals(uri.getScheme())))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Enter an HTTP or HTTPS server URL");
        return uri.resolve(path);
    }

    @ExceptionHandler(ResponseStatusException.class)
    ResponseEntity<Map<String, String>> error(ResponseStatusException error) {
        return ResponseEntity.status(error.getStatusCode()).body(Map.of("message", error.getReason()));
    }

    record Submission(String server, String token, String connectionId, String packet, String requestId) {
        @Override
        public String toString() {
            return "Transmission submission";
        }
    }
}
