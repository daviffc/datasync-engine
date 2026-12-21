package io.github.daviffc.datasync.pipeline;

public class PipelineAlreadyExistsException extends RuntimeException {

    public PipelineAlreadyExistsException(String name) {
        super("Pipeline '" + name + "' already exists");
    }
}
