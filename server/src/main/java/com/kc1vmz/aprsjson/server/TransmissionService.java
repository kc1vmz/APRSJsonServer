/*
 *
 * APRS JSON Server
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

package com.kc1vmz.aprsjson.server;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.AtomicMoveNotSupportedException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

@Service
final class TransmissionService {
    static final long STATUS_TTL_MS = 3_600_000;
    private final Sources sources;
    private final ObjectMapper mapper;
    private final Path file;
    private final long started = System.nanoTime();
    private final String boot = UUID.randomUUID().toString();
    private final Map<String, Pending> results = new LinkedHashMap<>();
    private final Map<UUID, ArrayDeque<Long>> requests = new HashMap<>();
    private Settings settings;

    TransmissionService(Sources sources, ObjectMapper mapper, @Value("${aprs.config-file}") Path config) throws IOException {
        this.sources = sources;
        this.mapper = mapper;
        file = config.toAbsolutePath().resolveSibling(config.getFileName() + ".tx.json");
        settings = Files.exists(file) ? mapper.readValue(file.toFile(), Settings.class)
                : new Settings(List.of(), Map.of());
    }

    @PostConstruct
    void initialize() {
        settings.connections().forEach((id, policy) -> sources.enableTransmission(id, policy.enabled()));
    }

    synchronized Map<String, Object> management() {
        return Map.of("clients", settings.clients().stream().map(this::publicClient).toList(),
                "connections", settings.connections(), "queueSize", 100);
    }

    private Map<String, Object> publicClient(Client client) {
        return Map.of("id", client.id(), "name", client.name(), "enabled", client.enabled(),
                "connections", client.connections());
    }

    synchronized Map<String, Object> createClient(ClientInput input) throws IOException {
        validateClient(input);
        String token = token();
        var client = new Client(UUID.randomUUID(), input.name().strip(), hash(token), input.enabled(), Set.copyOf(input.connections()));
        var clients = new ArrayList<>(settings.clients());
        clients.add(client);
        save(new Settings(clients, settings.connections()));
        return Map.of("client", publicClient(client), "token", token);
    }

    synchronized Map<String, Object> updateClient(UUID id, ClientInput input, boolean rotate) throws IOException {
        Client previous = client(id);
        validateClient(input);
        String token = rotate ? token() : "";
        Client replacement = new Client(id, input.name().strip(), rotate ? hash(token) : previous.hash(),
                input.enabled(), Set.copyOf(input.connections()));
        var clients = new ArrayList<>(settings.clients());
        clients.replaceAll(item -> item.id().equals(id) ? replacement : item);
        save(new Settings(clients, settings.connections()));
        return rotate ? Map.of("client", publicClient(replacement), "token", token)
                : Map.of("client", publicClient(replacement));
    }

    synchronized void policy(UUID id, Policy proposed) throws IOException {
        sources.transmitConnection(id);
        if (proposed.spacingMs() < 0 || proposed.spacingMs() > 60000)
            throw new IllegalArgumentException("Transmit spacing must be between 0 and 60000 ms");
        var policies = new HashMap<>(settings.connections());
        policies.put(id, proposed);
        save(new Settings(settings.clients(), policies));
        sources.enableTransmission(id, proposed.enabled());
    }

    private void validateClient(ClientInput input) {
        if (input.name() == null || input.name().isBlank() || input.name().length() > 80
                || input.connections() == null)
            throw new IllegalArgumentException("Client name and allowed connections are required");
        for (UUID id : input.connections()) sources.transmitConnection(id);
    }

    private Client client(UUID id) {
        return settings.clients().stream().filter(item -> item.id().equals(id)).findFirst()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Client not found"));
    }

    synchronized UUID authenticate(String authorization) {
        if (authorization == null || !authorization.startsWith("Bearer ") || authorization.length() > 256)
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Valid bearer token required");
        byte[] digest = hash(authorization.substring(7)).getBytes(StandardCharsets.US_ASCII);
        return settings.clients().stream().filter(Client::enabled)
                .filter(client -> MessageDigest.isEqual(digest, client.hash().getBytes(StandardCharsets.US_ASCII)))
                .map(Client::id).findFirst()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Invalid or revoked token"));
    }

    synchronized Reply submit(UUID clientId, JsonNode request) {
        if (request == null || !request.isObject() || !"lora-aprs-json".equals(request.path("protocol").asText())
                || !"1".equals(request.path("protocol_version").asText())
                || !"1.0".equals(request.path("schema_version").asText())
                || !"tx_request".equals(request.path("event").asText())
                || request.has("event_id") || request.has("sequence"))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid TX envelope");
        String requestId = request.path("request_id").asText();
        if (!request.path("request_id").isTextual() || requestId.isBlank() || requestId.length() > 128)
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "request_id must be 1–128 characters");
        UUID connection;
        try {
            connection = UUID.fromString(request.path("connection_id").asText());
        } catch (IllegalArgumentException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "connection_id is required");
        }
        Client client = client(clientId);
        if (!client.enabled() || !client.connections().contains(connection))
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Client cannot transmit on this connection");
        cleanup();
        String key = clientId + ":" + requestId;
        JsonNode options = request.path("options").isMissingNode() ? mapper.createObjectNode() : request.path("options");
        byte[] raw;
        try {
            if (!request.path("packet").isObject() || !request.path("packet").path("raw_tnc2_base64").isTextual())
                throw new IllegalArgumentException();
            String encoded = request.path("packet").path("raw_tnc2_base64").asText();
            raw = Base64.getDecoder().decode(encoded);
            if (!Base64.getEncoder().encodeToString(raw).equals(encoded)) throw new IllegalArgumentException();
        } catch (IllegalArgumentException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Canonical packet Base64 is required");
        }
        Pending previous = results.get(key);
        if (previous != null) {
            if (!connection.equals(previous.connection) || !Arrays.equals(digest(raw), previous.fingerprint)
                    || !options.equals(previous.options))
                throw new ResponseStatusException(HttpStatus.CONFLICT, "Request ID was used for different content");
            try {
                validateText(request, raw);
            } catch (IllegalArgumentException e) {
                var rejected = result(requestId, "rejected");
                rejected.put("code", "invalid_packet");
                rejected.put("reason", e.getMessage());
                return new Reply(422, rejected);
            }
            return new Reply(previous.httpStatus, Map.copyOf(previous.result));
        }
        if (results.size() >= 10000)
            throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS, "TX result capacity reached");
        ArrayDeque<Long> rate = requests.computeIfAbsent(clientId, ignored -> new ArrayDeque<>());
        long now = System.currentTimeMillis();
        while (!rate.isEmpty() && rate.peekFirst() < now - 60000) rate.removeFirst();
        if (rate.size() >= 60) throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS, "Limit is 60 new requests per minute");
        rate.addLast(now);
        Pending pending = new Pending(connection, raw, options.deepCopy(), result(requestId, "queued"));
        results.put(key, pending);
        try {
            validateText(request, raw);
            if (!options.isObject() || (options.has("append_rxt") && !options.path("append_rxt").equals(mapper.getNodeFactory().booleanNode(false)))
                    || (options.has("priority") && !Set.of("low", "normal", "high").contains(options.path("priority").asText())))
                throw new IllegalArgumentException("Unsupported transmit options");
            TransmitPacket packet = TransmitPacket.parse(raw);
            Connection config = sources.transmitConnection(connection);
            try {
                packet.validateFor(config.type());
            } catch (IllegalArgumentException unsupported) {
                reject(pending, "unsupported_packet", unsupported.getMessage());
                return new Reply(422, Map.copyOf(pending.result));
            }
            Policy policy = settings.connections().getOrDefault(connection, new Policy(false, 1000));
            if (!policy.enabled()) reject(pending, "tx_disabled", "Transmission is disabled for this connection");
            else if (config.type() == Connection.Type.APRS_IS && "-1".equals(config.passcode()))
                reject(pending, "tx_disabled", "APRS-IS requires a verified login passcode to transmit");
            else if (!sources.enqueue(connection, packet, policy.spacingMs(),
                    () -> allowed(clientId, connection), success -> complete(pending, success)))
                reject(pending, "connection_unavailable", "Connection is disconnected or its 100-packet queue is full");
        } catch (IllegalArgumentException e) {
            reject(pending, "invalid_packet", e.getMessage());
        } catch (ResponseStatusException e) {
            reject(pending, "connection_unavailable", "Connection is unavailable");
        }
        return pending.httpStatus == 202 ? new Reply(202, result(requestId, "queued"))
                : new Reply(pending.httpStatus, Map.copyOf(pending.result));
    }

    private void validateText(JsonNode request, byte[] raw) {
        JsonNode text = request.path("packet").path("tnc2");
        if (!text.isMissingNode() && (!text.isTextual() || !Arrays.equals(raw, text.asText().getBytes(StandardCharsets.UTF_8))))
            throw new IllegalArgumentException("TNC2 text differs from authoritative bytes");
    }

    private synchronized boolean allowed(UUID clientId, UUID connection) {
        Client client = client(clientId);
        return client.enabled() && client.connections().contains(connection)
                && settings.connections().getOrDefault(connection, new Policy(false, 1000)).enabled();
    }

    synchronized Reply status(UUID clientId, String requestId) {
        cleanup();
        Pending pending = results.get(clientId + ":" + requestId);
        if (pending == null) throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Unknown or expired request");
        if (!client(clientId).connections().contains(pending.connection))
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Connection permission revoked");
        return new Reply(200, Map.copyOf(pending.result));
    }

    private void complete(Pending pending, boolean sent) {
        if (!sent) {
            pending.result.put("code", "transport_failed");
            pending.result.put("reason", "Write failed or connection/authorization became unavailable. Delivery may be uncertain.");
        }
        pending.result.put("uptime_ms", (System.nanoTime() - started) / 1_000_000);
        pending.result.put("status", sent ? "sent" : "failed");
        pending.completedAt = System.currentTimeMillis();
    }

    private void reject(Pending pending, String code, String reason) {
        pending.httpStatus = 422;
        pending.result.put("status", "rejected");
        pending.result.put("code", code);
        pending.result.put("reason", reason);
        pending.completedAt = System.currentTimeMillis();
    }

    private Map<String, Object> result(String id, String status) {
        var result = new LinkedHashMap<String, Object>();
        result.put("protocol", "lora-aprs-json");
        result.put("protocol_version", "1");
        result.put("schema_version", "1.0");
        result.put("event", "tx_result");
        result.put("boot_id", boot);
        result.put("uptime_ms", (System.nanoTime() - started) / 1_000_000);
        result.put("request_id", id);
        result.put("status", status);
        return result;
    }

    private void cleanup() {
        long cutoff = System.currentTimeMillis() - STATUS_TTL_MS;
        results.values().removeIf(item -> item.completedAt > 0 && item.completedAt < cutoff);
    }

    private void save(Settings next) throws IOException {
        Files.createDirectories(file.getParent());
        Path temporary = Files.createTempFile(file.getParent(), "tx-settings-", ".json");
        try {
            mapper.writerWithDefaultPrettyPrinter().writeValue(temporary.toFile(), next);
            try {
                Files.move(temporary, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(temporary, file, StandardCopyOption.REPLACE_EXISTING);
            }
            settings = next;
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    private static String token() {
        byte[] bytes = new byte[32];
        new SecureRandom().nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    private static String hash(String token) {
        return HexFormat.of().formatHex(digest(token.getBytes(StandardCharsets.UTF_8)));
    }

    private static byte[] digest(byte[] bytes) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(bytes);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    record Reply(int status, Map<String, Object> body) {}
    record ClientInput(String name, boolean enabled, Set<UUID> connections) {}
    record Policy(boolean enabled, int spacingMs) {}
    record Client(UUID id, String name, String hash, boolean enabled, Set<UUID> connections) {}
    record Settings(List<Client> clients, Map<UUID, Policy> connections) {}
    private static final class Pending {
        final UUID connection;
        final byte[] fingerprint;
        final JsonNode options;
        final Map<String, Object> result;
        volatile long completedAt;
        int httpStatus = 202;

        Pending(UUID connection, byte[] raw, JsonNode options, Map<String, Object> result) {
            this.connection = connection;
            this.fingerprint = digest(raw);
            this.options = options;
            this.result = new ConcurrentHashMap<>(result);
        }
    }
}
