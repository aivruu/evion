package team.bytephoria.evion;

import org.jetbrains.annotations.NotNull;

import java.time.Duration;
import java.util.concurrent.Executor;
import java.util.function.Consumer;

/**
 * Represents a general-purpose scheduling abstraction used to execute delayed tasks.
 * <p>
 * Implementations of this interface are responsible for deferring the execution
 * of a {@link Runnable} for a specified amount of time. It is intentionally
 * framework-agnostic so that event handling systems can provide their own
 * scheduling backends.
 * <p>
 * This interface is used internally by {@link team.bytephoria.evion.EventBus}
 * to handle delayed event dispatching.
 */
public interface TaskScheduler {

    /**
     * Schedules a {@link Runnable} to be executed after the given delay.
     *
     * @param runnable           the runnable to execute
     * @param delayMillis        the delay before execution in milliseconds
     * @param executor           the executor responsible for running the task
     * @param throwableConsumer  the handler for exceptions thrown during execution
     */
    void schedule(
            final @NotNull Runnable runnable,
            final long delayMillis,
            final @NotNull Executor executor,
            final @NotNull Consumer<Throwable> throwableConsumer
    );

    /**
     * Convenience method to schedule a {@link Runnable} using a {@link Duration}
     * instead of a raw millisecond value.
     *
     * @param runnable           the runnable to execute
     * @param duration           the delay before execution
     * @param executor           the executor responsible for running the task
     * @param throwableConsumer  the handler for exceptions thrown during execution
     */
    default void schedule(
            final @NotNull Runnable runnable,
            final @NotNull Duration duration,
            final @NotNull Executor executor,
            final @NotNull Consumer<Throwable> throwableConsumer
    ) {
        this.schedule(runnable, duration.toMillis(), executor, throwableConsumer);
    }
}
