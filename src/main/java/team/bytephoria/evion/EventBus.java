package team.bytephoria.evion;

import org.jetbrains.annotations.Contract;
import org.jetbrains.annotations.NotNull;
import team.bytephoria.evion.core.DefaultEventBus;
import team.bytephoria.evion.event.Event;

import java.util.concurrent.Executor;
import java.util.function.Consumer;

/**
 * Core event dispatch system responsible for managing subscriptions
 * and delivering {@link Event} instances to registered listeners.
 * <p>
 * The {@code EventBus} implements a publish-subscribe architecture
 * that supports priorities, asynchronous execution, filtering,
 * conditional unregistration, cooldowns, and delayed dispatching.
 * <p>
 * A new instance is created via the {@link #builder()} factory.
 */
public interface EventBus {

    /**
     * Creates a new {@link Builder} for constructing an {@link EventBus} instance.
     *
     * @return a new builder instance
     */
    @Contract(" -> new")
    static EventBus.@NotNull Builder builder() {
        return DefaultEventBus.builder();
    }

    /**
     * Returns the unique name of this {@link EventBus}.
     *
     * @return the bus name
     */
    String name();

    /**
     * Registers a new listener for the specified event type.
     * <p>
     * The returned {@link SubscriptionConfigurator} allows fine-grained control
     * over how the event should be handled (e.g., priority, async mode, cooldown, etc.).
     *
     * @param eventClass the type of event to listen for
     * @param <T>        the event type
     * @return a fluent configurator for building the subscription
     */
    <T extends Event> SubscriptionConfigurator<T> subscribe(final @NotNull Class<T> eventClass);

    /**
     * Posts an event to all matching subscribers.
     * <p>
     * The event will be delivered according to priority ordering, cancellation state,
     * and asynchronous configurations.
     *
     * @param event the event instance to dispatch
     * @param <T>   the event type
     */
    <T extends Event> void post(final @NotNull T event);

    /**
     * Builder for creating {@link EventBus} instances.
     */
    interface Builder extends team.bytephoria.evion.util.Builder<EventBus> {

        /**
         * Sets the name of the {@link EventBus}.
         *
         * @param name the unique bus name
         * @return this builder
         */
        Builder name(final @NotNull String name);

        /**
         * Sets the executor used for asynchronous event handlers.
         *
         * @param executor the executor for async dispatching
         * @return this builder
         */
        Builder asyncExecutor(final @NotNull Executor executor);

        /**
         * Sets the scheduler used for delayed event handlers.
         *
         * @param taskScheduler the task scheduler implementation
         * @return this builder
         */
        Builder scheduler(final @NotNull TaskScheduler taskScheduler);

        /**
         * Sets a global exception handler to capture runtime errors
         * thrown during event processing.
         *
         * @param throwableConsumer the exception handler
         * @return this builder
         */
        Builder exceptionHandler(final @NotNull Consumer<Throwable> throwableConsumer);
    }
}
