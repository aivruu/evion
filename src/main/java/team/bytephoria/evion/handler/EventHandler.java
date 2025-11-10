package team.bytephoria.evion.handler;

/**
 * Functional interface representing a handler for a single {@link team.bytephoria.evion.event.Event}.
 * <p>
 * This is the most common type of event listener, invoked once for each event
 * of the corresponding type posted to the {@link team.bytephoria.evion.EventBus}.
 *
 * @param <T> the type of event to handle
 */
@FunctionalInterface
public interface EventHandler<T> {

    /**
     * Handles the specified event instance.
     *
     * @param event the event to process
     */
    void handle(T event);
}
