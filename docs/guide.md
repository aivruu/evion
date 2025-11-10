# Usage Guide

This guide demonstrates how to use **Evion** to build flexible and decoupled event-driven systems in Java.
Each section introduces a key configuration method from the fluent `SubscriptionConfigurator` API.

---

## 1. Defining Events

All events in Evion implement the `Event` interface.
They can be immutable records or standard classes.

```java
import team.bytephoria.evion.event.Event;

public record PlayerJoinEvent(String playerName) implements Event { }

public record PlayerQuitEvent(String playerName) implements Event { }
```

---

## 2. Setting Up the EventBus

The `EventBus` is the central hub for managing subscriptions and dispatching events.
You can name it, assign an async executor, and provide an optional task scheduler for delayed execution.

```java
import team.bytephoria.evion.EventBus;
import team.bytephoria.evion.core.scheduler.DefaultTaskScheduler;

import java.util.concurrent.Executors;

final EventBus eventBus = EventBus.builder()
        .name("Bytephoria")
        .asyncExecutor(Executors.newFixedThreadPool(4))
        .scheduler(new DefaultTaskScheduler(false))
        .build();
```

---

## 3. Subscribing to Events

Evion uses a **fluent configuration system** for registering event listeners.
Each configuration method adds specific behavior to the subscription.

```java
import team.bytephoria.evion.Subscription;
import team.bytephoria.evion.event.EventPriority;

final Subscription subscription = eventBus.subscribe(PlayerJoinEvent.class)
        .priority(EventPriority.HIGHEST)       // Execute before others
        .async()                               // Run asynchronously
        .cooldown(Duration.ofSeconds(2))       // Ignore if fired too frequently
        .delay(Duration.ofMillis(500))         // Execute half a second later
        .filter(event -> !event.playerName().equalsIgnoreCase("admin")) // Ignore admin joins
        .limit(3)                              // Execute only 3 times
        .until(event -> event.playerName().equals("stop")) // Unregister if player == "stop"
        .handler(event -> System.out.println("Welcome, " + event.playerName() + "!"));
```

This listener:

* Runs asynchronously.
* Waits 500ms before executing.
* Ignores players named “admin”.
* Executes only three times.
* Automatically unregisters if the player name is `"stop"`.

---

## 4. One-Time and Limited Executions

You can make a listener run **only once** or **a limited number of times**.

```java
// Executes once, then automatically unregisters
eventBus.subscribe(PlayerQuitEvent.class)
        .once()
        .handler(event -> System.out.println(event.playerName() + " left the server!"));

// Executes exactly twice
eventBus.subscribe(PlayerJoinEvent.class)
        .limit(2)
        .handler(event -> System.out.println("Join detected: " + event.playerName()));
```

---

## 5. Delayed and Scheduled Execution

If the `EventBus` has a `TaskScheduler` configured, you can delay event handling easily.

```java
eventBus.subscribe(PlayerJoinEvent.class)
        .delay(Duration.ofSeconds(3))
        .handler(event -> System.out.println("Delayed welcome for " + event.playerName()));
```

---

## 6. Cooldowns and Filters

Listeners can skip execution based on time (cooldowns) or custom filters.

```java
eventBus.subscribe(PlayerJoinEvent.class)
        .cooldown(Duration.ofSeconds(5))
        .filter(event -> event.playerName().startsWith("A"))
        .handler(event -> System.out.println("Accepted join: " + event.playerName()));
```

This listener will only execute for players whose names start with “A”,
and will ignore events fired within 5 seconds of the last accepted one.

---

## 7. Buffered (Batch) Listeners

Buffered listeners accumulate events and handle them in groups instead of individually.

```java
import team.bytephoria.evion.handler.BatchEventHandler;
import java.util.List;

eventBus.subscribe(PlayerJoinEvent.class)
        .buffer(5) // Process every 5 events
        .batchHandler((List<PlayerJoinEvent> events) -> {
            System.out.println("Batch of joins: " + events.size());
            events.forEach(e -> System.out.println(" - " + e.playerName()));
        });
```

When 5 `PlayerJoinEvent`s have been posted,
Evion will pass them together as a list to the batch handler.

---

## 8. Asynchronous Events

When `.async()` is enabled, the listener executes on the `Executor` provided to the `EventBus` builder.
This is ideal for I/O or CPU-heavy tasks that should not block the main thread.

```java
eventBus.subscribe(PlayerJoinEvent.class)
        .async()
        .handler(event -> {
            System.out.println("Async handling for " + event.playerName());
            // Perform database or external API call here
        });
```

Alternatively, you can mark an event itself as asynchronous by implementing the `Async` interface:

```java
import team.bytephoria.evion.event.Async;
import team.bytephoria.evion.event.Event;

public record PlayerLoginEvent(String playerName) implements Event, Async { }
```

This makes all listeners of `PlayerLoginEvent` run asynchronously - even if `.async()` is not specified in their subscription.

---

## 9. Cancellable Events

Evion supports cancellable events through the `Cancellable` interface.
Once an event is cancelled, all lower-priority subscribers will be skipped automatically.

```java
import team.bytephoria.evion.event.Cancellable;
import team.bytephoria.evion.event.Event;

public final class PlayerDamageEvent implements Event, Cancellable {

    private boolean cancelled;
    private final String player;
    private final double damage;

    public PlayerDamageEvent(final String player, final double damage) {
        this.player = player;
        this.damage = damage;
    }

    @Override
    public boolean isCancelled() {
        return this.cancelled;
    }

    @Override
    public void setCancelled(final boolean cancelled) {
        this.cancelled = cancelled;
    }

    public String player() { 
        return player; 
    }
    
    public double damage() { 
        return damage; 
    }
}
```

Example:

```java
eventBus.subscribe(PlayerDamageEvent.class)
        .handler(event -> {
            if (event.damage() > 10) {
                event.setCancelled(true);
                System.out.println("Attack blocked — too much damage!");
            }
        });

eventBus.subscribe(PlayerDamageEvent.class)
        .priority(EventPriority.LOWEST)
        .handler(event -> System.out.println("This will not run if the event was cancelled."));
```

---

## 10. Posting Events

Posting events is simple.
All registered subscribers for the event type (and its superclasses/interfaces) will be executed.

```java
eventBus.post(new PlayerJoinEvent("Fory"));
eventBus.post(new PlayerJoinEvent("Fory2"));
eventBus.post(new PlayerJoinEvent("Fory3"));
eventBus.post(new PlayerQuitEvent("Fory4"));
```

---

## 11. Unregistering

Subscriptions can be manually unregistered at any time.

```java
subscription.unregister();
```

Once unregistered, the subscriber becomes inactive and will be cleaned up automatically.

---

## Summary of Configuration Methods

| Method                               | Description                                                  |
|--------------------------------------|--------------------------------------------------------------|
| `priority(EventPriority)`            | Sets the listener's execution order.                         |
| `async()`                            | Runs the listener asynchronously.                            |
| `once()`                             | Executes only once.                                          |
| `limit(int)`                         | Restricts how many times the listener is executed.           |
| `cooldown(Duration)`                 | Adds a delay between allowed executions.                     |
| `filter(Predicate<T>)`               | Adds a pre-execution filter condition.                       |
| `delay(Duration)`                    | Defers execution by a specified duration.                    |
| `buffer(int)`                        | Groups multiple events for batch processing.                 |
| `until(Predicate<T>)`                | Automatically unregisters when the predicate returns `true`. |
| `handler(EventHandler<T>)`           | Registers a single-event handler.                            |
| `batchHandler(BatchEventHandler<T>)` | Registers a batch handler for buffered events.               |
