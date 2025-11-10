package team.bytephoria.evion.event;

/**
 * Represents an {@link Event} that can be cancelled before it completes propagation.
 * <p>
 * When an event implementing this interface is cancelled,
 * subsequent listeners with lower priority will not be invoked.
 */
public interface Cancellable {

    /**
     * Marks this event as cancelled or not.
     *
     * @param cancelled {@code true} to cancel, {@code false} to resume normal flow
     */
    void setCancelled(final boolean cancelled);

    /**
     * Checks whether this event has been cancelled.
     *
     * @return {@code true} if cancelled, otherwise {@code false}
     */
    boolean isCancelled();
}
