package team.bytephoria.evion.handler;

import team.bytephoria.evion.event.Event;

import java.util.List;

/**
 * Functional interface representing a handler for a batch of {@link Event} instances.
 * <p>
 * This interface is used when a listener is registered with {@code buffer(size > 0)}.
 * Once the configured buffer threshold is reached, the accumulated events
 * are passed together to this handler.
 *
 * @param <T> the type of event handled in the batch
 * @see team.bytephoria.evion.SubscriptionConfigurator#buffer(int)
 */
@FunctionalInterface
public interface BatchEventHandler<T extends Event> {

    /**
     * Handles a batch of events that have been collected by the buffer.
     *
     * @param events the list of buffered events
     */
    void handleBatch(final List<T> events);
}
