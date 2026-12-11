package com.cloudsim.coordinator;

/**
 * Lifecycle state of a submitted simulation run.
 */
public enum RunStatus {
    PENDING,
    RUNNING,
    RECOVERING,
    COMPLETED,
    FAILED,
    REJECTED
}
