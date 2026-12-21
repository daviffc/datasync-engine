package io.github.daviffc.datasync.deadletter;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.daviffc.datasync.pipeline.PipelineService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;

@RestController
public class DeadLetterController {

    private final DeadLetterRepository repository;
    private final PipelineService pipelines;
    private final ObjectMapper objectMapper;

    public DeadLetterController(DeadLetterRepository repository, PipelineService pipelines, ObjectMapper objectMapper) {
        this.repository = repository;
        this.pipelines = pipelines;
        this.objectMapper = objectMapper;
    }

    /** Most recent rejected records of a pipeline, newest first. */
    @GetMapping("/api/pipelines/{name}/dead-letters")
    public List<DeadLetterResponse> list(@PathVariable String name,
                                         @RequestParam(defaultValue = "100") int limit) {
        pipelines.get(name);
        int bounded = Math.max(1, Math.min(limit, 1_000));
        return repository.findByPipeline(name, bounded).stream().map(this::toResponse).toList();
    }

    private DeadLetterResponse toResponse(DeadLetter deadLetter) {
        JsonNode payload;
        try {
            payload = deadLetter.payload() == null ? null : objectMapper.readTree(deadLetter.payload());
        } catch (JsonProcessingException e) {
            payload = objectMapper.getNodeFactory().textNode(deadLetter.payload());
        }
        return new DeadLetterResponse(deadLetter.id(), deadLetter.runId(), deadLetter.stage(), deadLetter.reason(),
                payload, deadLetter.createdAt());
    }

    public record DeadLetterResponse(long id, Long runId, String stage, String reason, JsonNode payload, Instant createdAt) {
    }
}
