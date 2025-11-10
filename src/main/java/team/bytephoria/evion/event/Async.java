package team.bytephoria.evion.event;

/**
 * Marker interface indicating that an {@link Event} is inherently asynchronous.
 * <p>
 * Events implementing this interface are always dispatched on a background thread,
 * regardless of whether the subscriber itself is marked as asynchronous.
 */
public interface Async {}
