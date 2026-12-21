package io.github.daviffc.datasync.pipeline.definition;

import java.util.List;

/**
 * Thrown when a pipeline definition cannot be parsed or breaks a validation rule.
 */
public class InvalidPipelineDefinitionException extends RuntimeException {

    private final List<String> errors;

    public InvalidPipelineDefinitionException(List<String> errors) {
        super("Invalid pipeline definition: " + String.join("; ", errors));
        this.errors = List.copyOf(errors);
    }

    public List<String> errors() {
        return errors;
    }
}
