package com.example.msgintel;

import org.springframework.data.jpa.repository.JpaRepository;

public interface MessageRepository extends JpaRepository<StoredMessage, String> {
}
