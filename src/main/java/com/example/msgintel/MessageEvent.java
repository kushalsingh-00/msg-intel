package com.example.msgintel;

import java.time.Instant;

public record MessageEvent(String id, String sender, String recipient, String body, Instant receivedAt) {
}
