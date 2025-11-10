package team.bytephoria.evion.core.internal;

import org.jetbrains.annotations.NotNull;
import team.bytephoria.evion.event.Event;
import team.bytephoria.evion.event.EventPriority;

import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

public final class ListenerRegistry {

    private final Map<Class<? extends Event>, EnumMap<EventPriority, CopyOnWriteArrayList<Subscriber<? extends Event>>>>
            registry = new ConcurrentHashMap<>();

    public <T extends Event> void register(final @NotNull Class<T> eventType, final @NotNull Subscriber<T> subscriber) {
        final EnumMap<EventPriority, CopyOnWriteArrayList<Subscriber<? extends Event>>> priorityMap =
                this.registry.computeIfAbsent(eventType, ignored -> new EnumMap<>(EventPriority.class));

        final CopyOnWriteArrayList<Subscriber<? extends Event>> subscribers =
                priorityMap.computeIfAbsent(subscriber.priority(), ignored -> new CopyOnWriteArrayList<>());

        subscribers.add(subscriber);
    }

    public boolean cleanupInactive(final @NotNull Class<?> eventType, final @NotNull EventPriority eventPriority) {
        final EnumMap<EventPriority, CopyOnWriteArrayList<Subscriber<? extends Event>>> priorityMap = this.registry.get(eventType);
        if (priorityMap == null) {
            return false;
        }

        final CopyOnWriteArrayList<Subscriber<? extends Event>> subscribers = priorityMap.get(eventPriority);
        if (subscribers == null || subscribers.isEmpty()) {
            return false;
        }

        return subscribers.removeIf(subscriber -> !subscriber.isActive());
    }

    public void visitHierarchy(
            final @NotNull Class<?> eventClass,
            final @NotNull Consumer<EnumMap<EventPriority, CopyOnWriteArrayList<Subscriber<?>>>> consumer
    ) {
        Class<?> current = eventClass;
        while (current != null) {
            final EnumMap<EventPriority, CopyOnWriteArrayList<Subscriber<?>>> directMap = this.registry.get(current);
            if (directMap != null) {
                consumer.accept(directMap);
            }

            for (final Class<?> iface : current.getInterfaces()) {
                if (!Event.class.isAssignableFrom(iface)) {
                    continue;
                }

                final EnumMap<EventPriority, CopyOnWriteArrayList<Subscriber<?>>> interfaceMap = this.registry.get(iface);
                if (interfaceMap != null) {
                    consumer.accept(interfaceMap);
                }
            }

            current = current.getSuperclass();
        }
    }
}
