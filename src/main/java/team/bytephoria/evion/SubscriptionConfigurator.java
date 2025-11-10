package team.bytephoria.evion;

import org.jetbrains.annotations.NotNull;
import team.bytephoria.evion.event.Event;
import team.bytephoria.evion.event.EventPriority;
import team.bytephoria.evion.handler.BatchEventHandler;
import team.bytephoria.evion.handler.EventHandler;

import java.time.Duration;
import java.util.function.Predicate;

/**
 * Defines a fluent, builder-style configurator for creating and registering
 * {@link Subscription} instances on an {@link EventBus}.
 * <p>
 * This interface allows fine-grained control over event execution behavior,
 * such as priority ordering, asynchronous handling, filtering, cooldowns,
 * conditional unregistration, delayed execution, and batched dispatching.
 * <p>
 * The configuration is finalized once a handler is attached via
 * {@link #handler(EventHandler)} or {@link #batchHandler(BatchEventHandler)}.
 *
 * @param <T> the type of {@link Event} this subscription handles
 */
public interface SubscriptionConfigurator<T extends Event> {

    /**
     * Defines the execution eventPriority of this subscription.
     * <p>
     * Listeners with higher {@link EventPriority} values are invoked before those
     * with lower values during event propagation.
     *
     * @param eventPriority the {@link EventPriority} defining the listener's execution order
     * @return this configurator instance for method chaining
     */
    @NotNull SubscriptionConfigurator<T> priority(final @NotNull EventPriority eventPriority);

    /**
     * Marks this subscription to execute asynchronously.
     * <p>
     * When enabled, the event handler will run in the background using the
     * {@link java.util.concurrent.Executor} configured on the parent {@link EventBus}.
     *
     * @return this configurator instance for method chaining
     */
    @NotNull SubscriptionConfigurator<T> async();

    /**
     * Restricts this listener to execute only once.
     * <p>
     * This is equivalent to {@code limit(1)}.
     *
     * @return this configurator instance for method chaining
     */
    @NotNull SubscriptionConfigurator<T> once();

    /**
     * Defines the maximum number of times this subscription can be triggered.
     * <p>
     * When the specified number of invocations is reached, the subscription
     * is automatically unregistered.
     * <p>
     * A negative or zero value indicates no limit.
     *
     * @param times the maximum number of allowed executions
     * @return this configurator instance for method chaining
     */
    @NotNull SubscriptionConfigurator<T> limit(final int times);

    /**
     * Applies a cooldown period between handler executions.
     * <p>
     * During the cooldown period, additional events of the same type are ignored.
     *
     * @param duration the minimum time that must pass between executions
     * @return this configurator instance for method chaining
     */
    @NotNull SubscriptionConfigurator<T> cooldown(final @NotNull Duration duration);

    /**
     * Sets a condition that automatically unregisters the subscription
     * when the provided predicate evaluates to {@code true}.
     * <p>
     * This condition is tested after each event execution.
     *
     * @param condition a predicate determining when to unregister
     * @return this configurator instance for method chaining
     */
    @NotNull SubscriptionConfigurator<T> until(final @NotNull Predicate<T> condition);

    /**
     * Adds a pre-filter that must evaluate to {@code true} before the event handler executes.
     * <p>
     * Multiple filters can be added, and all must pass for the listener to run.
     *
     * @param condition the predicate used to validate event execution
     * @return this configurator instance for method chaining
     */
    @NotNull SubscriptionConfigurator<T> filter(final @NotNull Predicate<T> condition);

    /**
     * Enables buffered (batched) event handling.
     * <p>
     * Events are accumulated until the buffer reaches the specified size,
     * at which point they are passed together to a {@link BatchEventHandler}.
     *
     * @param size the number of events required before dispatching the batch
     * @return this configurator instance for method chaining
     * @see #batchHandler(BatchEventHandler)
     */
    @NotNull SubscriptionConfigurator<T> buffer(final int size);

    /**
     * Applies a fixed delay before executing this listener.
     * <p>
     * The delay is applied each time the event handler is triggered.
     *
     * @param duration the delay before handler execution
     * @return this configurator instance for method chaining
     */
    @NotNull SubscriptionConfigurator<T> delay(final @NotNull Duration duration);

    /**
     * Registers a handler for single-event processing.
     * <p>
     * This method finalizes the configuration and attaches the handler
     * to the parent {@link EventBus}. Once invoked, the subscription
     * becomes active and starts listening for the specified event type.
     *
     * @param eventHandler the handler responsible for processing each event
     * @return the resulting {@link Subscription} instance
     */
    @NotNull Subscription handler(final @NotNull EventHandler<T> eventHandler);

    /**
     * Registers a handler for batched-event processing.
     * <p>
     * This method requires a buffer to be configured via {@link #buffer(int)} beforehand.
     * When the buffer reaches its capacity, all accumulated events are passed
     * to the provided {@link BatchEventHandler} for grouped processing.
     *
     * @param batchEventHandler the handler that processes a batch of events
     * @return the resulting {@link Subscription} instance
     * @throws IllegalStateException if no buffer has been configured
     */
    @NotNull Subscription batchHandler(final @NotNull BatchEventHandler<T> batchEventHandler);
}
