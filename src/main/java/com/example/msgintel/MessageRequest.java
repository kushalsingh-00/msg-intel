package com.example.msgintel;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public record MessageRequest(
        @NotBlank String sender,
        @NotBlank String recipient,
        @NotBlank @Size(max = 5000) String body) {
}
