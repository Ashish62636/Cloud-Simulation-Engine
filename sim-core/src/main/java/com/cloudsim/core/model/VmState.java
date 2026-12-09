package com.cloudsim.core.model;

/**
 * VM lifecycle states including optimistic-placement rejection.
 */
public enum VmState {
    CREATED,
    PLACED,
    RUNNING,
    REJECTED,
    DESTROYED
}
