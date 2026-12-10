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

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Locale;

/** Validated TNC2 bytes and transport encoding. */
record TransmitPacket(byte[] raw, String source, String[] route, byte[] information) {
    static TransmitPacket parse(byte[] raw) {
        if (raw.length == 0 || raw.length > 4096) throw new IllegalArgumentException("Packet size must be 1–4096 bytes");
        int colon = -1;
        for (int i = 0; i < raw.length; i++) {
            if (raw[i] == 13 || raw[i] == 10) throw new IllegalArgumentException("Packet contains CR or LF");
            if (raw[i] == ':' && colon < 0) colon = i;
        }
        if (colon < 0) throw new IllegalArgumentException("Missing information separator");
        String header = new String(raw, 0, colon, StandardCharsets.US_ASCII);
        int arrow = header.indexOf('>');
        if (arrow < 1) throw new IllegalArgumentException("Missing source or destination");
        String source = header.substring(0, arrow);
        String[] route = header.substring(arrow + 1).split(",", -1);
        if (!source.matches("[A-Za-z0-9]+(-[A-Za-z0-9]+)?"))
            throw new IllegalArgumentException("Invalid source address");
        for (String address : route) {
            if (!address.matches("[A-Za-z0-9]+(-[A-Za-z0-9]+)?\\*?"))
                throw new IllegalArgumentException("Invalid destination or path address");
        }
        return new TransmitPacket(raw.clone(), source, route, Arrays.copyOfRange(raw, colon + 1, raw.length));
    }

    void validateFor(Connection.Type type) {
        switch (type) {
            case KISS_TCP, KISS_SERIAL -> kiss();
            case APRS_IS -> {
                if (raw.length > 510) throw new IllegalArgumentException("APRS-IS packet exceeds 510 bytes");
            }
            case KENWOOD_SERIAL -> {
                ax25Address(source);
                if (route.length > 9) throw new IllegalArgumentException("Too many AX.25 path addresses");
                for (String address : route) ax25Address(address);
                if (information.length == 0 || information.length > 255)
                    throw new IllegalArgumentException("Kenwood information must be 1–255 bytes");
                for (byte value : information)
                    if (value < 32 || value > 126)
                        throw new IllegalArgumentException("Kenwood requires printable ASCII information");
            }
            default -> { }
        }
    }

    byte[] kiss() {
        if (route.length > 9) throw new IllegalArgumentException("Too many AX.25 path addresses");
        var frame = new ByteArrayOutputStream();
        frame.write(0);
        writeAddress(frame, route[0], false, false);
        writeAddress(frame, source, route.length == 1, false);
        for (int i = 1; i < route.length; i++) writeAddress(frame, route[i], i == route.length - 1, true);
        frame.write(3);
        frame.write(0xf0);
        frame.writeBytes(information);
        var escaped = new ByteArrayOutputStream();
        escaped.write(0xc0);
        for (byte value : frame.toByteArray()) {
            switch (value & 255) {
                case 0xc0 -> escaped.writeBytes(new byte[] {(byte) 0xdb, (byte) 0xdc});
                case 0xdb -> escaped.writeBytes(new byte[] {(byte) 0xdb, (byte) 0xdd});
                default -> escaped.write(value);
            }
        }
        escaped.write(0xc0);
        return escaped.toByteArray();
    }

    private static String ax25Address(String text) {
        String value = text.replaceFirst("\\*$", "").toUpperCase(Locale.ROOT);
        KenwoodSession.validateAddress(value);
        return value;
    }

    private static void writeAddress(ByteArrayOutputStream output, String text, boolean last, boolean path) {
        String[] parts = ax25Address(text).split("-");
        String call = "%-6s".formatted(parts[0]);
        for (int i = 0; i < 6; i++) output.write(call.charAt(i) << 1);
        int ssid = parts.length > 1 ? Integer.parseInt(parts[1]) : 0;
        output.write(0x60 | (ssid << 1) | (last ? 1 : 0) | (path && text.endsWith("*") ? 0x80 : 0));
    }
}
