package io.github.daviffc.datasync.pipeline.definition;

import jakarta.validation.constraints.NotBlank;

/**
 * @param cron Spring cron expression with six fields: second, minute, hour, day of month, month, day of week
 */
public record ScheduleSpec(@NotBlank @ValidCron String cron) {
}
