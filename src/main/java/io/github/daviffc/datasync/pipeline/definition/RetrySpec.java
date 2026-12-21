package io.github.daviffc.datasync.pipeline.definition;

import com.fasterxml.jackson.annotation.JsonIgnore;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Positive;

/**
 * Exponential backoff policy: the n-th retry waits {@code initialBackoffMs * multiplier^(n-1)},
 * capped at {@code maxBackoffMs}. A {@code Retry-After} header from the server takes precedence.
 *
 * @param maxAttempts total attempts, including the first one
 */
public record RetrySpec(
        @Min(1) @Max(10) Integer maxAttempts,
        @Positive Integer initialBackoffMs,
        @Positive Integer maxBackoffMs,
        @DecimalMin("1.0") @DecimalMax("10.0") Double multiplier) {

    public RetrySpec {
        maxAttempts = maxAttempts == null ? 5 : maxAttempts;
        initialBackoffMs = initialBackoffMs == null ? 500 : initialBackoffMs;
        maxBackoffMs = maxBackoffMs == null ? 30_000 : maxBackoffMs;
        multiplier = multiplier == null ? 2.0 : multiplier;
    }

    public static RetrySpec defaults() {
        return new RetrySpec(null, null, null, null);
    }

    @JsonIgnore
    @AssertTrue(message = "maxBackoffMs must be greater than or equal to initialBackoffMs")
    public boolean isBackoffRangeValid() {
        return maxBackoffMs >= initialBackoffMs;
    }
}
