package team.bytephoria.evion.core.internal;

import org.jetbrains.annotations.Contract;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import team.bytephoria.evion.Subscription;
import team.bytephoria.evion.TaskScheduler;
import team.bytephoria.evion.event.Event;
import team.bytephoria.evion.event.EventPriority;
import team.bytephoria.evion.handler.BatchEventHandler;
import team.bytephoria.evion.handler.EventHandler;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Predicate;

public final class Subscriber<T extends Event> implements Subscription {

    private final AtomicBoolean active = new AtomicBoolean(true);

    private final ListenerRegistry listenerRegistry;
    private final Class<T> eventType;
    private final EventPriority eventPriority;
    private final boolean async;
    private final long delayMillis;
    private final int bufferSize;

    private final PredicateChain<T> filters;
    private final AtomicInteger remainingExecutions;
    private final Cooldown cooldown;
    private final Until<T> untilCondition;

    private final EventHandler<T> singleEventHandler;
    private final BatchEventHandler<T> batchEventHandler;
    private final TaskScheduler taskScheduler;

    private final List<T> buffer;

    public Subscriber(
            final @NotNull ListenerRegistry listenerRegistry,
            final @NotNull Class<T> eventType,
            final @NotNull EventPriority eventPriority,
            final boolean async,
            final long delayMillis,
            final int bufferSize,
            final @NotNull PredicateChain<T> filters,
            final int executionLimit,
            final @NotNull Cooldown cooldown,
            final @NotNull Until<T> untilCondition,
            final @Nullable EventHandler<T> singleEventHandler,
            final @Nullable BatchEventHandler<T> batchEventHandler,
            final @Nullable TaskScheduler taskScheduler
    ) {
        this.listenerRegistry = listenerRegistry;
        this.eventType = eventType;
        this.eventPriority = eventPriority;
        this.async = async;
        this.delayMillis = delayMillis;
        this.bufferSize = bufferSize;
        this.filters = filters;
        this.remainingExecutions = new AtomicInteger(executionLimit);
        this.cooldown = cooldown;
        this.untilCondition = untilCondition;
        this.singleEventHandler = singleEventHandler;
        this.batchEventHandler = batchEventHandler;
        this.buffer = bufferSize > 0 ? new ArrayList<>(bufferSize) : null;
        this.taskScheduler = taskScheduler;
    }

    public Class<T> type() {
        return this.eventType;
    }

    public EventPriority priority() {
        return this.eventPriority;
    }

    public boolean async() {
        return this.async;
    }

    public boolean isBatchSubscriber() {
        return this.bufferSize > 0;
    }

    @Override
    public void unregister() {
        this.active.set(false);
        this.listenerRegistry.cleanupInactive(this.eventType, this.eventPriority);
    }

    public boolean isActive() {
        return this.active.get();
    }

    public boolean shouldExecute(final @NotNull T event) {
        return this.isActive() && this.filters.test(event) && this.cooldown.tryPass();
    }

    public void afterExecution(final @NotNull T event) {
        if (this.untilCondition.test(event)) {
            this.unregister();
            return;
        }

        if (this.remainingExecutions.get() > 0 && this.remainingExecutions.decrementAndGet() == 0) {
            this.unregister();
        }
    }

    public void executeSingle(
            final @NotNull T event,
            final @NotNull Executor executor,
            final @NotNull Consumer<Throwable> errorHandler
    ) {
        Objects.requireNonNull(this.singleEventHandler);

        final Runnable runnable = () -> {
            try {
                this.singleEventHandler.handle(event);
                this.afterExecution(event);
            } catch (Throwable throwable) {
                errorHandler.accept(throwable);
            }
        };

        if (this.delayMillis > 0 && this.taskScheduler != null) {
            this.taskScheduler.schedule(runnable, this.delayMillis, executor, errorHandler);
            return;
        }

        if (this.async) {
            executor.execute(runnable);
        } else {
            runnable.run();
        }
    }

    public boolean executeBuffered(
            final @NotNull T event,
            final @NotNull Executor executor,
            final @NotNull Consumer<Throwable> errorHandler
    ) {
        Objects.requireNonNull(this.buffer);
        Objects.requireNonNull(this.batchEventHandler);

        synchronized (this.buffer) {
            this.buffer.add(event);
            if (this.buffer.size() < this.bufferSize) {
                return false;
            }

            final List<T> snapshot = new ArrayList<>(this.buffer);
            this.buffer.clear();

            final Runnable runnable = () -> {
                try {
                    this.batchEventHandler.handleBatch(snapshot);
                    this.afterExecution(event);
                } catch (Throwable throwable) {
                    errorHandler.accept(throwable);
                }
            };

            if (this.delayMillis > 0 && this.taskScheduler != null) {
                this.taskScheduler.schedule(runnable, this.delayMillis, executor, errorHandler);
                return true;
            }

            if (this.async) {
                executor.execute(runnable);
            } else {
                runnable.run();
            }

            return true;
        }
    }

    public static final class Cooldown {

        private final long minIntervalMillis;
        private volatile long lastExecution = 0L;

        public Cooldown(final @Nullable Duration duration) {
            this.minIntervalMillis = duration == null ? 0L : Math.max(0L, duration.toMillis());
        }

        public boolean tryPass() {
            if (this.minIntervalMillis <= 0L) {
                return true;
            }

            final long now = System.currentTimeMillis();
            if (now - this.lastExecution >= this.minIntervalMillis) {
                this.lastExecution = now;
                return true;
            }

            return false;
        }
    }

    public static final class PredicateChain<T> {

        private final List<Predicate<T>> chain = new ArrayList<>();
        public void add(final @NotNull Predicate<T> predicate) {
            this.chain.add(predicate);
        }

        public boolean test(final @NotNull T event) {
            for (final Predicate<T> predicate : this.chain) {
                if (!predicate.test(event)) {
                    return false;
                }
            }

            return true;
        }

        @Contract(" -> new")
        public static <X> @NotNull PredicateChain<X> empty() {
            return new PredicateChain<>();
        }
    }

    public record Until<T>(Predicate<T> predicate) {

        @Contract("_ -> new")
        public static <T> @NotNull Until<T> of(final @NotNull Predicate<T> predicate) {
            return new Until<>(predicate);
        }

        public boolean test(final @NotNull T event) {
            return this.predicate != null && this.predicate.test(event);
        }

        @Contract(" -> new")
        public static <T> @NotNull Until<T> none() {
            return new Until<>(null);
        }
    }
}
