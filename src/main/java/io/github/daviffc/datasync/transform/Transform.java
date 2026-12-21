package io.github.daviffc.datasync.transform;

import java.util.Map;

/**
 * One compiled transformation rule.
 */
@FunctionalInterface
interface Transform {

    /**
     * @return the transformed record (a new map or the same one), or {@code null} to filter it out
     * @throws TransformException to reject the record with a reason
     */
    Map<String, Object> apply(Map<String, Object> record);
}
