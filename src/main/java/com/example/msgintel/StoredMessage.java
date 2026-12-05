package com.example.msgintel;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "messages")
public class StoredMessage {
    @Id private String id;
    @Column(nullable = false) private String sender;
    @Column(nullable = false) private String recipient;
    @Column(nullable = false, length = 5000) private String body;
    @Column(nullable = false) private Instant receivedAt;

    protected StoredMessage() {
    }

    StoredMessage(MessageEvent e) {
        this.id = e.id();
        this.sender = e.sender();
        this.recipient = e.recipient();
        this.body = e.body();
        this.receivedAt = e.receivedAt();
    }

    public String getId() { return id; }
    public String getSender() { return sender; }
    public String getRecipient() { return recipient; }
    public String getBody() { return body; }
    public Instant getReceivedAt() { return receivedAt; }
}
