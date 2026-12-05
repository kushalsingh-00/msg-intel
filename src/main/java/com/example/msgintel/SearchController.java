package com.example.msgintel;

import java.util.List;
import java.util.Map;
import org.springframework.ai.vectorstore.SearchRequest;
import org.springframework.ai.vectorstore.VectorStore;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
public class SearchController {
    private final VectorStore vectorStore;

    public SearchController(VectorStore vectorStore) {
        this.vectorStore = vectorStore;
    }

    public record Hit(String id, String body, Map<String, Object> metadata, Double score) {
    }

    @GetMapping("/api/search")
    public List<Hit> search(@RequestParam("q") String q,
                            @RequestParam(name = "k", defaultValue = "3") int k) {
        if (q.isBlank() || k < 1 || k > 20) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "q is required and k must be 1-20");
        }
        return vectorStore.similaritySearch(SearchRequest.builder().query(q).topK(k).build()).stream()
                .map(d -> new Hit(d.getId(), d.getText(), d.getMetadata(), d.getScore()))
                .toList();
    }
}
