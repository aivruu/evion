package team.bytephoria.evion.core.scheduler;

import org.jetbrains.annotations.NotNull;
import team.bytephoria.evion.TaskScheduler;

import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

public final class DefaultTaskScheduler implements TaskScheduler {

    private final ScheduledExecutorService scheduledExecutorService;

    public DefaultTaskScheduler(final boolean daemon) {
        this.scheduledExecutorService = Executors.newSingleThreadScheduledExecutor(r -> {
            final Thread thread = new Thread(r, "Evion-Scheduler");
            thread.setDaemon(daemon);
            return thread;
        });
    }

    @Override
    public void schedule(
            final @NotNull Runnable runnable,
            final long delayMillis,
            final @NotNull Executor executor,
            final @NotNull Consumer<Throwable> throwableConsumer
    ) {
        this.scheduledExecutorService.schedule(() -> executor.execute(runnable), delayMillis, TimeUnit.MILLISECONDS);
    }

    public void shutdown() {
        this.scheduledExecutorService.shutdown();
    }

}
