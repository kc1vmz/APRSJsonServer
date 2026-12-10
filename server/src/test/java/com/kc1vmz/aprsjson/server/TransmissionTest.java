package com.kc1vmz.aprsjson.server;

import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.*;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.reactive.context.ReactiveWebServerApplicationContext;

class TransmissionTest {
    @TempDir Path directory;
    final ObjectMapper mapper = new ObjectMapper().findAndRegisterModules();

    @Test
    void combinedTxCapabilityTracksEnabledExistingSources() throws Exception {
        Sources sources = sources();
        try {
            UUID first = sources.save(null, connection(Connection.Type.TNC2_TCP, 8001, false));
            UUID second = sources.save(null, connection(Connection.Type.KISS_TCP, 8002, false));
            assertTx(sources.combined, false);
            sources.enableTransmission(first, true);
            assertTx(sources.combined, true);
            assertTx(sources.feed(first), true);
            assertTx(sources.feed(second), false);
            sources.enableTransmission(second, true);
            sources.enableTransmission(first, false);
            assertTx(sources.combined, true);
            sources.delete(second);
            assertTx(sources.combined, false);
            sources.enableTransmission(second, true);
            assertTx(sources.combined, false);
        } finally {
            sources.stop();
        }
    }

    private void assertTx(Feed feed, boolean enabled) throws Exception {
        byte[] record = feed.stream().next().block(Duration.ofSeconds(2));
        JsonNode capabilities = mapper.readTree(record).path("capabilities");
        assertThat(capabilities.path("features").toString().contains("\"tx\"")).isEqualTo(enabled);
        assertThat(capabilities.has("tx_status_ttl_ms")).isEqualTo(enabled);
        if (enabled) assertThat(capabilities.path("tx_status_ttl_ms").asLong())
                .isEqualTo(TransmissionService.STATUS_TTL_MS);
    }

    @Test
    void applicationRoutesManagementAndClientTokenLifecycle() throws Exception {
        try (var context = new SpringApplicationBuilder(ServerApplication.class)
                .run("--server.port=0", "--server.address=127.0.0.1", "--aprs.api.port=0",
                        "--aprs.api.address=127.0.0.1", "--aprs.config-file=" + directory.resolve("app.json"))) {
            int port = ((ReactiveWebServerApplicationContext) context).getWebServer().getPort();
            var http = HttpClient.newHttpClient();
            URI root = URI.create("http://127.0.0.1:" + port);
            var response = http.send(HttpRequest.newBuilder(root.resolve("/")).GET().build(), HttpResponse.BodyHandlers.ofString());
            assertThat(response.body()).contains("Transmitting clients");
            var created = post(http, root.resolve("/manage/tx/clients"), "",
                    mapper.valueToTree(Map.of("name", "LAN app", "enabled", true, "connections", List.of())));
            assertThat(created.statusCode()).isEqualTo(200);
            JsonNode body = mapper.readTree(created.body());
            assertThat(body.path("token").asText()).hasSize(43);
            var service = context.getBean(TransmissionService.class);
            assertThat(service.management().toString()).doesNotContain(body.path("token").asText());
            assertThat(service.authenticate("Bearer " + body.path("token").asText()).toString())
                    .isEqualTo(body.path("client").path("id").asText());
        }
    }

    @Test
    void capsPendingQueueAtOneHundredAndFailsQueuedPacketsOnPause() throws Exception {
        Sources sources = sources();
        try (var upstream = new ServerSocket(0)) {
            upstream.setSoTimeout(5000);
            UUID source = sources.save(null, connection(Connection.Type.TNC2_TCP, upstream.getLocalPort(), true));
            try (Socket peer = upstream.accept()) {
                peer.setSoTimeout(3000);
                var service = new TransmissionService(sources, mapper, directory.resolve("connections.json"));
                var input = new TransmissionService.ClientInput("Test", true, Set.of(source));
                UUID first = service.authenticate("Bearer " + service.createClient(input).get("token"));
                UUID second = service.authenticate("Bearer " + service.createClient(input).get("token"));
                service.policy(source, new TransmissionService.Policy(true, 60000));
                await().atMost(Duration.ofSeconds(3)).until(() -> sources.dashboard().toString().contains("CONNECTED"));
                service.submit(first, request(source, "start", "N0CALL>APRS:start"));
                assertThat(new BufferedReader(new InputStreamReader(peer.getInputStream())).readLine()).isEqualTo("N0CALL>APRS:start");
                for (int i = 0; i < 100; i++)
                    assertThat(service.submit(i % 2 == 0 ? first : second,
                            request(source, "queued-" + i, "N0CALL>APRS:queued")).status()).isEqualTo(202);
                var full = service.submit(second, request(source, "overflow", "N0CALL>APRS:full"));
                assertThat(full.status()).isEqualTo(422);
                assertThat(full.body()).containsEntry("status", "rejected");
                sources.active(source, false);
                assertThat(service.status(first, "queued-0").body()).containsEntry("status", "failed");
            }
        } finally {
            sources.stop();
        }
    }

    private Sources sources() throws Exception {
        var version = new ApplicationVersionAccessor();
        ReflectionTestUtils.setField(version, "applicationName", "APRS JSON Server");
        ReflectionTestUtils.setField(version, "version", "test");
        return new Sources(mapper, directory.resolve("connections.json"), "N0CALL", version);
    }

    private Connection connection(Connection.Type type, int port, boolean active) {
        return new Connection(null, "Test", type, active, "127.0.0.1", port,
                "N0CALL", "12345", null, "COM1", 9600, null, null, "N0CALL", 32);
    }

    private JsonNode request(UUID source, String id, String packet) {
        return mapper.valueToTree(Map.of("protocol", "lora-aprs-json", "protocol_version", "1",
                "schema_version", "1.0", "event", "tx_request", "request_id", id,
                "connection_id", source.toString(), "packet", Map.of("tnc2", packet,
                        "raw_tnc2_base64", Base64.getEncoder().encodeToString(packet.getBytes(StandardCharsets.UTF_8)))));
    }

    @Test
    void authenticatesScopesDeduplicatesAndWritesExactlyOnce() throws Exception {
        Sources sources = sources();
        try (var upstream = new ServerSocket(0)) {
            upstream.setSoTimeout(5000);
            UUID source = sources.save(null, connection(Connection.Type.TNC2_TCP, upstream.getLocalPort(), true));
            try (Socket received = upstream.accept()) {
                received.setSoTimeout(1000);
                var service = new TransmissionService(sources, mapper, directory.resolve("connections.json"));
                var input = new TransmissionService.ClientInput("Test client", true, Set.of(source));
                var created = service.createClient(input);
                String token = (String) created.get("token");
                UUID client = service.authenticate("Bearer " + token);
                service.policy(source, new TransmissionService.Policy(true, 0));
                await().atMost(Duration.ofSeconds(3)).until(() ->
                        sources.dashboard().toString().contains("CONNECTED"));
                try (var api = new ApiResource(new PacketApi(sources, mapper, "127.0.0.1", 0, service, "", ""))) {
                    var http = HttpClient.newHttpClient();
                    URI endpoint = URI.create("http://127.0.0.1:" + api.api.port() + "/api/v1/aprs/tx");
                    var body = request(source, "one", "OTHER-7>APRS,WIDE1-1:>test");
                    assertThat(post(http, endpoint, "", body).statusCode()).isEqualTo(401);
                    HttpResponse<String> queued = post(http, endpoint, token, body);
                    assertThat(queued.statusCode()).isEqualTo(202);
                    assertThat(mapper.readTree(queued.body()).path("status").asText()).isEqualTo("queued");
                    var line = new BufferedReader(new InputStreamReader(received.getInputStream(), StandardCharsets.UTF_8));
                    assertThat(line.readLine()).isEqualTo("OTHER-7>APRS,WIDE1-1:>test");
                    await().atMost(Duration.ofSeconds(3)).until(() ->
                            "sent".equals(service.status(client, "one").body().get("status")));
                    assertThat(post(http, endpoint, token, body).statusCode()).isEqualTo(202);
                    assertThatThrownBy(line::readLine).isInstanceOf(SocketTimeoutException.class);
                    assertThat(post(http, endpoint, token, request(source, "one", "OTHER>APRS:changed")).statusCode())
                            .isEqualTo(409);
                    assertThat(post(http, endpoint, token, request(source, "bad", "NOT A PACKET")).statusCode()).isEqualTo(422);
                    String file = Files.readString(directory.resolve("connections.json.tx.json"));
                    assertThat(file).doesNotContain(token);
                    var reloaded = new TransmissionService(sources, mapper, directory.resolve("connections.json"));
                    assertThat(reloaded.authenticate("Bearer " + token)).isEqualTo(client);
                    var rotated = reloaded.updateClient(client, input, true);
                    assertThatThrownBy(() -> reloaded.authenticate("Bearer " + token)).isInstanceOf(ResponseStatusException.class);
                    assertThat(reloaded.authenticate("Bearer " + rotated.get("token"))).isEqualTo(client);
                    reloaded.updateClient(client, new TransmissionService.ClientInput("Test client", false, Set.of(source)), false);
                    assertThatThrownBy(() -> reloaded.authenticate("Bearer " + rotated.get("token")))
                            .isInstanceOf(ResponseStatusException.class);
                }
            }
        } finally {
            sources.stop();
        }
    }

    private HttpResponse<String> post(HttpClient http, URI endpoint, String token, JsonNode body) throws Exception {
        return http.send(HttpRequest.newBuilder(endpoint).timeout(Duration.ofSeconds(5))
                .header("Authorization", "Bearer " + token).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body))).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void encodesKissAndSerialTnc2WithoutLosingBinaryInformation() throws Exception {
        byte[] raw = "OTHER-7>APRS,WIDE1-1*:".getBytes(StandardCharsets.US_ASCII);
        var packetBytes = new ByteArrayOutputStream();
        packetBytes.writeBytes(raw);
        packetBytes.writeBytes(new byte[] {0x1c, (byte) 0xc0, (byte) 0xdb, (byte) 0xff});
        var packet = TransmitPacket.parse(packetBytes.toByteArray());
        assertThat(new KissReader(new ByteArrayInputStream(packet.kiss())).read()).isEqualTo(packet.raw());
        for (var type : List.of(Connection.Type.KISS_SERIAL, Connection.Type.TNC2_SERIAL)) {
            var transport = new SerialTransport(connection(type, 1, false));
            var output = new ByteArrayOutputStream();
            ReflectionTestUtils.setField(transport, "output", output);
            transport.send(packet);
            if (type == Connection.Type.KISS_SERIAL)
                assertThat(new KissReader(new ByteArrayInputStream(output.toByteArray())).read()).isEqualTo(packet.raw());
            else assertThat(output.toByteArray()).endsWith((byte) 13, (byte) 10).startsWith(packet.raw());
        }
        assertThatThrownBy(() -> TransmitPacket.parse("CALL-S>APRS:test".getBytes()).validateFor(Connection.Type.KISS_TCP))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> packet.validateFor(Connection.Type.KENWOOD_SERIAL)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void writesAprsIsAndKissTcp() throws Exception {
        var version = new ApplicationVersionAccessor.ApplicationVersion("APRS JSON Server", "test", "", "", "", "", "");
        for (var type : List.of(Connection.Type.APRS_IS, Connection.Type.KISS_TCP)) {
            try (var listener = new ServerSocket(0);
                 var transport = new SocketTransport(connection(type, listener.getLocalPort(), false), version)) {
                transport.connect();
                try (Socket peer = listener.accept()) {
                    peer.setSoTimeout(1000);
                    var packet = TransmitPacket.parse("OTHER>APRS:>hello".getBytes(StandardCharsets.US_ASCII));
                    transport.send(packet);
                    if (type == Connection.Type.KISS_TCP)
                        assertThat(new KissReader(peer.getInputStream()).read()).isEqualTo(packet.raw());
                    else {
                        var reader = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.US_ASCII));
                        assertThat(reader.readLine()).contains("vers APRSJSONServer test");
                        assertThat(reader.readLine()).isEqualTo("OTHER>APRS:>hello");
                    }
                }
            }
        }
    }

    @Test
    void kenwoodSetsRequestedSourceAndPathAndRestoresMonitorCallsign() throws Exception {
        var input = new PipedInputStream();
        var prompts = new PipedOutputStream(input);
        var capture = new ByteArrayOutputStream();
        OutputStream output = new OutputStream() {
            @Override public void write(int value) throws IOException {
                capture.write(value);
                if (value == 13 || value == 3) {
                    prompts.write("cmd:".getBytes(StandardCharsets.US_ASCII));
                    prompts.flush();
                }
            }
        };
        try (var session = new KenwoodSession(input, output, connection(Connection.Type.KENWOOD_SERIAL, 1, false))) {
            session.initialize();
            session.send(TransmitPacket.parse("OTHER-7>APRS,WIDE1-1:>hello".getBytes(StandardCharsets.US_ASCII)));
            String commands = capture.toString(StandardCharsets.US_ASCII);
            assertThat(commands).contains("MYCALL OTHER-7\r", "UNPROTO APRS VIA WIDE1-1\r", "CONVERS\r", ">hello\r")
                    .endsWith("MYCALL N0CALL\r");
        } finally {
            prompts.close();
            input.close();
        }
    }

    private record ApiResource(PacketApi api) implements AutoCloseable {
        public void close() { api.stop(); }
    }
}
