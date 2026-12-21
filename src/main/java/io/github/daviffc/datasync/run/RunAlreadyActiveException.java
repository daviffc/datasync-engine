package io.github.daviffc.datasync.run;

public class RunAlreadyActiveException extends RuntimeException {

    public RunAlreadyActiveException(String pipelineName) {
        super("Pipeline '" + pipelineName + "' already has a run in progress");
    }
}
