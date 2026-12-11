package com.cloudsim.core;

/**
 * Simulation event types covering VM placement/lifecycle and Cloudlet execution.
 */
public enum EventType {
    VM_CREATE,
    VM_PLACEMENT_REQUEST,
    HOST_PLACEMENT_ACK,
    HOST_PLACEMENT_REJECT,
    VM_DESTROY,
    VM_RELEASE_ACK,
    CLOUDLET_SUBMIT,
    CLOUDLET_EXEC_REQUEST,
    CLOUDLET_FINISH,
    CLOUDLET_COMPLETE
}
