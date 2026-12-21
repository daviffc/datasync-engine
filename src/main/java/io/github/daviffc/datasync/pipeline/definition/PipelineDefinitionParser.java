package io.github.daviffc.datasync.pipeline.definition;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.cfg.MapperBuilder;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Parses pipeline definitions from YAML or JSON and validates them with Bean Validation.
 * Parsing is strict: unknown properties are rejected so that typos do not silently fall back to defaults.
 */
@Component
public class PipelineDefinitionParser {

    public enum Format { JSON, YAML }

    private final ObjectMapper jsonMapper;
    private final ObjectMapper yamlMapper;
    private final Validator validator;

    public PipelineDefinitionParser(Validator validator) {
        this.validator = validator;
        this.jsonMapper = configure(JsonMapper.builder());
        this.yamlMapper = configure(YAMLMapper.builder());
    }

    public PipelineDefinition parse(String content, Format format) {
        if (content == null || content.isBlank()) {
            throw new InvalidPipelineDefinitionException(List.of("definition is empty"));
        }
        ObjectMapper mapper = format == Format.YAML ? yamlMapper : jsonMapper;
        PipelineDefinition definition;
        try {
            definition = mapper.readValue(content, PipelineDefinition.class);
        } catch (JsonProcessingException e) {
            throw new InvalidPipelineDefinitionException(List.of(describe(e)));
        }
        if (definition == null) {
            throw new InvalidPipelineDefinitionException(List.of("definition is empty"));
        }
        validate(definition);
        return definition;
    }

    public void validate(PipelineDefinition definition) {
        Set<ConstraintViolation<PipelineDefinition>> violations = validator.validate(definition);
        if (!violations.isEmpty()) {
            List<String> errors = violations.stream()
                    .map(v -> v.getPropertyPath() + ": " + v.getMessage())
                    .sorted()
                    .collect(Collectors.toList());
            throw new InvalidPipelineDefinitionException(errors);
        }
    }

    /** Serializes a definition to the canonical JSON form stored in the database. */
    public String toJson(PipelineDefinition definition) {
        try {
            return jsonMapper.writeValueAsString(definition);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Could not serialize pipeline definition " + definition.name(), e);
        }
    }

    /** Reads a definition previously written by {@link #toJson(PipelineDefinition)}. */
    public PipelineDefinition fromStoredJson(String json) {
        try {
            return jsonMapper.readValue(json, PipelineDefinition.class);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Stored pipeline definition is not readable", e);
        }
    }

    private static String describe(JsonProcessingException e) {
        String message = e.getOriginalMessage();
        if (e instanceof JsonMappingException mappingException) {
            String path = mappingException.getPath().stream()
                    .map(ref -> ref.getFieldName() != null ? ref.getFieldName() : "[" + ref.getIndex() + "]")
                    .collect(Collectors.joining("."))
                    .replace(".[", "[");
            if (!path.isEmpty()) {
                return path + ": " + message;
            }
        }
        if (e.getLocation() != null) {
            return message + " (line " + e.getLocation().getLineNr() + ", column " + e.getLocation().getColumnNr() + ")";
        }
        return message;
    }

    private static <M extends ObjectMapper, B extends MapperBuilder<M, B>> M configure(B builder) {
        return builder
                .enable(MapperFeature.ACCEPT_CASE_INSENSITIVE_ENUMS)
                .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .serializationInclusion(JsonInclude.Include.NON_NULL)
                .addModule(new JavaTimeModule())
                .build();
    }
}
