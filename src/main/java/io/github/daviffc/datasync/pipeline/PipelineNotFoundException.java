package io.github.daviffc.datasync.pipeline;

public class PipelineNotFoundException extends RuntimeException {

    public PipelineNotFoundException(String name) {
        super("Pipeline '" + name + "' does not exist");
    }
}
