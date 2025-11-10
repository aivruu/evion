package team.bytephoria.evion.core.internal;

import org.jetbrains.annotations.Contract;
import org.jetbrains.annotations.NotNull;

import java.util.concurrent.Executor;

public final class MoreExecutors {

    private MoreExecutors() {}

    @Contract(pure = true)
    public static @NotNull Executor direct() {
        return Runnable::run;
    }

}
