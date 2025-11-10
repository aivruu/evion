package team.bytephoria.evion.event;

/**
 * Defines the relative execution order of event listeners.
 * <p>
 * Listeners registered with higher priority values are invoked
 * before those with lower priority during event dispatch.
 */
public enum EventPriority {

    /** Executed first. */
    LOWEST,

    /** Executed after {@link #LOWEST}. */
    LOW,

    /** Default execution order. */
    NORMAL,

    /** Executed before most other listeners. */
    HIGH,

    /** Executed last, typically for overrides or cleanup. */
    HIGHEST
}
