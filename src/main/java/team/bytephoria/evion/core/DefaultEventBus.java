package team.bytephoria.evion.core;

import org.jetbrains.annotations.Contract;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import team.bytephoria.evion.EventBus;
import team.bytephoria.evion.Subscription;
import team.bytephoria.evion.SubscriptionConfigurator;
import team.bytephoria.evion.TaskScheduler;
import team.bytephoria.evion.core.internal.ListenerRegistry;
import team.bytephoria.evion.core.internal.MoreExecutors;
import team.bytephoria.evion.core.internal.Subscriber;
import team.bytephoria.evion.event.Async;
import team.bytephoria.evion.event.Cancellable;
import team.bytephoria.evion.event.Event;
import team.bytephoria.evion.event.EventPriority;
import team.bytephoria.evion.handler.BatchEventHandler;
import team.bytephoria.evion.handler.EventHandler;

import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.function.Consumer;
import java.util.function.Predicate;

public final class DefaultEventBus implements EventBus {

    private final ListenerRegistry listenerRegistry = new ListenerRegistry();
    private final String name;
    private final Executor executor;
    private final TaskScheduler taskScheduler;
    private final Consumer<Throwable> throwableConsumer;

    public DefaultEventBus(
            final @NotNull String name,
            final @NotNull Executor executor,
            final @Nullable TaskScheduler taskScheduler,
            final @NotNull Consumer<Throwable> throwableConsumer
    ) {
        this.name = name;
        this.executor = executor;
        this.taskScheduler = taskScheduler;
        this.throwableConsumer = throwableConsumer;
    }

    @Contract(value = " -> new", pure = true)
    public static @NotNull EventBus.Builder builder() {
        return new Builder();
    }

    @Override
    public @NotNull String name() {
        return this.name;
    }

    @Override
    @Contract(value = "_ -> new", pure = true)
    public <T extends Event> @NotNull SubscriptionConfigurator<T> subscribe(final @NotNull Class<T> eventType) {
        return new Configurator<>(eventType, this.listenerRegistry, this.taskScheduler);
    }

    @Override
    public <T extends Event> void post(final @NotNull T event) {
        final Class<?> eventClass = event.getClass();
        final boolean cancellable = event instanceof Cancellable;
        final Cancellable cancellableEvent = cancellable ? (Cancellable) event : null;

        final EnumMap<EventPriority, CopyOnWriteArrayList<Subscriber<?>>> subscribersByPriority = new EnumMap<>(EventPriority.class);
        for (final EventPriority eventPriority : EventPriority.values()) {
            subscribersByPriority.put(eventPriority, new CopyOnWriteArrayList<>());
        }

        this.listenerRegistry.visitHierarchy(eventClass, subscriberMap -> {
            for (final EventPriority eventPriority : EventPriority.values()) {
                final CopyOnWriteArrayList<Subscriber<?>> subscribers = subscriberMap.get(eventPriority);
                if (subscribers != null) {
                    subscribersByPriority.get(eventPriority).addAll(subscribers);
                }
            }
        });

        boolean cancelled = cancellable && cancellableEvent.isCancelled();
        for (final EventPriority eventPriority : EventPriority.values()) {
            if (cancelled) {
                break;
            }

            final CopyOnWriteArrayList<Subscriber<?>> subscribers = subscribersByPriority.get(eventPriority);
            if (subscribers == null || subscribers.isEmpty()) {
                continue;
            }

            for (final Subscriber<?> rawSubscriber : subscribers) {
                final Subscriber<T> subscriber = narrow(rawSubscriber);
                if (!subscriber.isActive()) {
                    continue;
                }

                if (!subscriber.type().isAssignableFrom(eventClass)) {
                    continue;
                }

                if (!subscriber.shouldExecute(event)) {
                    continue;
                }

                final boolean asyncExecution = subscriber.async() || (event instanceof Async);
                final Executor executorToUse = asyncExecution ? this.executor : MoreExecutors.direct();

                if (subscriber.isBatchSubscriber()) {
                    subscriber.executeBuffered(event, executorToUse, this.throwableConsumer);
                } else {
                    subscriber.executeSingle(event, executorToUse, this.throwableConsumer);
                }

                if (cancellable && cancellableEvent.isCancelled()) {
                    cancelled = true;
                    break;
                }
            }
        }

    }

    final static class Configurator<T extends Event> implements SubscriptionConfigurator<T> {

        private final Class<T> eventType;
        private final ListenerRegistry listenerRegistry;
        private final TaskScheduler taskScheduler;

        private EventPriority eventPriority = EventPriority.NORMAL;
        private boolean async;
        private int executionLimit = -1;
        private Duration cooldownDuration = Duration.ZERO;
        private Predicate<T> unregisterCondition;
        private final List<Predicate<T>> filters = new ArrayList<>();
        private Duration delayDuration;
        private int bufferSize;

        public Configurator(
                final @NotNull Class<T> eventType,
                final @NotNull ListenerRegistry listenerRegistry,
                final @Nullable TaskScheduler taskScheduler
        ) {
            this.eventType = eventType;
            this.listenerRegistry = listenerRegistry;
            this.taskScheduler = taskScheduler;
        }

        @Override
        public @NotNull SubscriptionConfigurator<T> priority(final @NotNull EventPriority eventPriority) {
            this.eventPriority = eventPriority;
            return this;
        }

        @Override
        public @NotNull SubscriptionConfigurator<T> async() {
            this.async = true;
            return this;
        }

        @Override
        public @NotNull SubscriptionConfigurator<T> once() {
            this.executionLimit = 1;
            return this;
        }

        @Override
        public @NotNull SubscriptionConfigurator<T> limit(final int times) {
            this.executionLimit = times;
            return this;
        }

        @Override
        public @NotNull SubscriptionConfigurator<T> cooldown(final @NotNull Duration duration) {
            this.cooldownDuration = duration;
            return this;
        }

        @Override
        public @NotNull SubscriptionConfigurator<T> until(final @NotNull Predicate<T> condition) {
            this.unregisterCondition = condition;
            return this;
        }

        @Override
        public @NotNull SubscriptionConfigurator<T> filter(final @NotNull Predicate<T> condition) {
            this.filters.add(condition);
            return this;
        }

        @Override
        public @NotNull SubscriptionConfigurator<T> buffer(final int size) {
            this.bufferSize = size;
            return this;
        }

        @Override
        public @NotNull SubscriptionConfigurator<T> delay(final @NotNull Duration duration) {
            this.delayDuration = duration;
            return this;
        }

        @Override
        public @NotNull Subscription handler(final @NotNull EventHandler<T> eventHandler) {
            Objects.requireNonNull(eventHandler, "eventHandler");

            if (this.bufferSize > 0) {
                throw new IllegalStateException("Buffer is configured. Use batchHandler() instead.");
            }

            final Subscriber.PredicateChain<T> predicateChain = Subscriber.PredicateChain.empty();
            for (final Predicate<T> filter : this.filters) {
                predicateChain.add(filter);
            }

            final Subscriber<T> subscriber = new Subscriber<>(
                    this.listenerRegistry,
                    this.eventType,
                    this.eventPriority,
                    this.async,
                    this.delayDuration == null ? 0L : Math.max(0L, this.delayDuration.toMillis()),
                    0,
                    predicateChain,
                    Math.max(1, this.executionLimit),
                    new Subscriber.Cooldown(this.cooldownDuration),
                    this.unregisterCondition == null ? Subscriber.Until.none() : Subscriber.Until.of(this.unregisterCondition),
                    eventHandler,
                    null,
                    this.taskScheduler
            );

            this.listenerRegistry.register(this.eventType, subscriber);
            return subscriber;
        }

        @Override
        public @NotNull Subscription batchHandler(final @NotNull BatchEventHandler<T> batchHandler) {
            Objects.requireNonNull(batchHandler, "batchHandler");

            if (this.bufferSize <= 0) {
                throw new IllegalStateException("batchHandler requires buffer(size > 0)");
            }

            final Subscriber.PredicateChain<T> predicateChain = Subscriber.PredicateChain.empty();
            for (final Predicate<T> filter : this.filters) {
                predicateChain.add(filter);
            }

            final Subscriber<T> subscriber = new Subscriber<>(
                    this.listenerRegistry,
                    this.eventType,
                    this.eventPriority,
                    this.async,
                    this.delayDuration == null ? 0L : Math.max(0L, this.delayDuration.toMillis()),
                    this.bufferSize,
                    predicateChain,
                    Math.max(1, this.executionLimit),
                    new Subscriber.Cooldown(this.cooldownDuration),
                    this.unregisterCondition == null ? Subscriber.Until.none() : new Subscriber.Until<>(this.unregisterCondition),
                    null,
                    batchHandler,
                    this.taskScheduler
            );

            this.listenerRegistry.register(this.eventType, subscriber);
            return subscriber;
        }
    }

    final static class Builder implements EventBus.Builder {

        private String name;
        private Executor asyncExecutor;
        private TaskScheduler taskScheduler;
        private Consumer<Throwable> exceptionHandler;

        Builder() {
        }

        @Override
        public @NotNull EventBus.Builder name(final @NotNull String name) {
            this.name = name;
            return this;
        }

        @Override
        public @NotNull EventBus.Builder asyncExecutor(final @NotNull Executor executor) {
            this.asyncExecutor = executor;
            return this;
        }

        @Override
        public @NotNull EventBus.Builder scheduler(final @NotNull TaskScheduler taskScheduler) {
            this.taskScheduler = taskScheduler;
            return this;
        }

        @Override
        public @NotNull EventBus.Builder exceptionHandler(final @NotNull Consumer<Throwable> exceptionHandler) {
            this.exceptionHandler = exceptionHandler;
            return this;
        }

        @Override
        public @NotNull EventBus build() {
            return new DefaultEventBus(
                    Objects.requireNonNull(this.name, "EventBus name cannot be null"),
                    Objects.requireNonNullElse(this.asyncExecutor, MoreExecutors.direct()),
                    this.taskScheduler,
                    Objects.requireNonNullElse(this.exceptionHandler, Throwable::printStackTrace)
            );
        }
    }

    @SuppressWarnings("unchecked")
    private static <T extends Event> Subscriber<T> narrow(final @NotNull Subscriber<?> subscriber) {
        return (Subscriber<T>) subscriber;
    }

}
