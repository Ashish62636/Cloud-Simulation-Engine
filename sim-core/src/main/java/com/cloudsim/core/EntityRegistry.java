package com.cloudsim.core;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Deterministic bidirectional lookup table mapping logical {@code long} entity IDs to names.
 *
 * <p>ID {@code 0L} is reserved for the Broker/Datacenter logical process.
 */
public final class EntityRegistry {

    private final Map<Long, String> idToName = new LinkedHashMap<>();
    private final Map<String, Long> nameToId = new LinkedHashMap<>();
    private long nextEntityId = 1L;

    public EntityRegistry() {
        idToName.put(PartitionRouter.BROKER_ENTITY_ID, "broker");
        nameToId.put("broker", PartitionRouter.BROKER_ENTITY_ID);
    }

    /**
     * Registers an entity with the next deterministic sequential ID.
     */
    public long register(String name) {
        Objects.requireNonNull(name, "name must not be null");
        if (nameToId.containsKey(name)) {
            throw new IllegalArgumentException("Duplicate entity name: " + name);
        }
        long id = nextEntityId++;
        idToName.put(id, name);
        nameToId.put(name, id);
        return id;
    }

    /**
     * Registers an entity under an explicit logical ID.
     */
    public void registerWithId(long id, String name) {
        Objects.requireNonNull(name, "name must not be null");
        if (id <= 0L) {
            throw new IllegalArgumentException("Entity id must be >= 1, got " + id);
        }
        if (idToName.containsKey(id) || nameToId.containsKey(name)) {
            throw new IllegalArgumentException("Duplicate entity id or name: " + id + " / " + name);
        }
        idToName.put(id, name);
        nameToId.put(name, id);
        if (id >= nextEntityId) {
            nextEntityId = id + 1L;
        }
    }

    public String nameOf(long id) {
        String name = idToName.get(id);
        if (name == null) {
            throw new IllegalArgumentException("Unknown entity id: " + id);
        }
        return name;
    }

    public long idOf(String name) {
        Long id = nameToId.get(name);
        if (id == null) {
            throw new IllegalArgumentException("Unknown entity name: " + name);
        }
        return id;
    }

    public Map<Long, String> entries() {
        return Collections.unmodifiableMap(idToName);
    }
}
