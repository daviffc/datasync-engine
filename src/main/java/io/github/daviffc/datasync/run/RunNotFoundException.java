package io.github.daviffc.datasync.run;

public class RunNotFoundException extends RuntimeException {

    public RunNotFoundException(long id) {
        super("Run " + id + " does not exist");
    }
}
