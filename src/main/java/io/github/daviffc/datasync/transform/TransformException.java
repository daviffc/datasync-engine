package io.github.daviffc.datasync.transform;

/**
 * Raised by a rule when a record cannot be transformed; the record is rejected, not the run.
 */
public class TransformException extends RuntimeException {

    public TransformException(String message) {
        super(message);
    }
}
