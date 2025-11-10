package team.bytephoria.evion;

/**
 * Represents an active subscription registered within an {@link EventBus}.
 * <p>
 * A subscription links a listener (event handler) to a specific {@link team.bytephoria.evion.event.Event}
 * type and its associated configuration.
 * <p>
 * Subscriptions may be explicitly unregistered or automatically removed when
 * execution limits, {@code once()} conditions, or {@code until()} predicates are met.
 */
public interface Subscription {

    /**
     * Unregisters this subscription from its parent {@link EventBus}.
     * <p>
     * After unregistration, the listener becomes inactive and will no longer
     * receive any future event invocations.
     */
    void unregister();
}
