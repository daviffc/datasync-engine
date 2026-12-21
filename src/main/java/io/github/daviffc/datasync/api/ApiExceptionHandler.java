package io.github.daviffc.datasync.api;

import io.github.daviffc.datasync.pipeline.PipelineAlreadyExistsException;
import io.github.daviffc.datasync.pipeline.PipelineNotFoundException;
import io.github.daviffc.datasync.pipeline.definition.InvalidPipelineDefinitionException;
import io.github.daviffc.datasync.run.RunAlreadyActiveException;
import io.github.daviffc.datasync.run.RunNotFoundException;
import org.springframework.core.task.TaskRejectedException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/**
 * Maps domain exceptions to RFC 9457 problem details.
 */
@RestControllerAdvice
public class ApiExceptionHandler {

    @ExceptionHandler(InvalidPipelineDefinitionException.class)
    public ResponseEntity<ProblemDetail> handleInvalidDefinition(InvalidPipelineDefinitionException e) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, "The pipeline definition is invalid");
        problem.setTitle("Invalid pipeline definition");
        problem.setProperty("errors", e.errors());
        return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(problem);
    }

    @ExceptionHandler(PipelineNotFoundException.class)
    public ResponseEntity<ProblemDetail> handleNotFound(PipelineNotFoundException e) {
        return problem(HttpStatus.NOT_FOUND, "Pipeline not found", e.getMessage());
    }

    @ExceptionHandler(PipelineAlreadyExistsException.class)
    public ResponseEntity<ProblemDetail> handleAlreadyExists(PipelineAlreadyExistsException e) {
        return problem(HttpStatus.CONFLICT, "Pipeline already exists", e.getMessage());
    }

    @ExceptionHandler(RunAlreadyActiveException.class)
    public ResponseEntity<ProblemDetail> handleRunActive(RunAlreadyActiveException e) {
        return problem(HttpStatus.CONFLICT, "Run already in progress", e.getMessage());
    }

    @ExceptionHandler(RunNotFoundException.class)
    public ResponseEntity<ProblemDetail> handleRunNotFound(RunNotFoundException e) {
        return problem(HttpStatus.NOT_FOUND, "Run not found", e.getMessage());
    }

    @ExceptionHandler(TaskRejectedException.class)
    public ResponseEntity<ProblemDetail> handleSaturated(TaskRejectedException e) {
        return problem(HttpStatus.SERVICE_UNAVAILABLE, "Engine busy", "Too many runs are queued; try again later");
    }

    static ResponseEntity<ProblemDetail> problem(HttpStatus status, String title, String detail) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, detail);
        problem.setTitle(title);
        return ResponseEntity.status(status).body(problem);
    }
}
