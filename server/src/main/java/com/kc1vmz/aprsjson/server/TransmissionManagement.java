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

import java.io.IOException;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

@RestController
@RequestMapping("/manage/tx")
final class TransmissionManagement {
    private final TransmissionService service;

    TransmissionManagement(TransmissionService service) {
        this.service = service;
    }

    @GetMapping
    Map<String, Object> settings() {
        return service.management();
    }

    @PostMapping(value = "/clients", consumes = MediaType.APPLICATION_JSON_VALUE)
    Mono<Map<String, Object>> create(@RequestBody TransmissionService.ClientInput input) {
        return blocking(() -> service.createClient(input));
    }

    @PutMapping(value = "/clients/{id}", consumes = MediaType.APPLICATION_JSON_VALUE)
    Mono<Map<String, Object>> update(@PathVariable UUID id, @RequestBody TransmissionService.ClientInput input) {
        return blocking(() -> service.updateClient(id, input, false));
    }

    @PostMapping(value = "/clients/{id}/rotate", consumes = MediaType.APPLICATION_JSON_VALUE)
    Mono<Map<String, Object>> rotate(@PathVariable UUID id, @RequestBody TransmissionService.ClientInput input) {
        return blocking(() -> service.updateClient(id, input, true));
    }

    @PutMapping(value = "/connections/{id}", consumes = MediaType.APPLICATION_JSON_VALUE)
    Mono<Map<String, Boolean>> policy(@PathVariable UUID id, @RequestBody TransmissionService.Policy policy) {
        return blocking(() -> {
            service.policy(id, policy);
            return Map.of("saved", true);
        });
    }

    @ExceptionHandler(IllegalArgumentException.class)
    @ResponseStatus(org.springframework.http.HttpStatus.BAD_REQUEST)
    Map<String, String> invalid(IllegalArgumentException e) {
        return Map.of("message", e.getMessage());
    }

    @ExceptionHandler(IOException.class)
    @ResponseStatus(org.springframework.http.HttpStatus.INTERNAL_SERVER_ERROR)
    Map<String, String> persistence() {
        return Map.of("message", "Could not save transmitting client settings");
    }

    private static <T> Mono<T> blocking(Callable<T> work) {
        return Mono.fromCallable(work).subscribeOn(Schedulers.boundedElastic());
    }
}
