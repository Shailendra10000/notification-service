package com.example.demo.cancellation;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * Remembers recently handled eventIds, so a redelivered event does not notify a customer twice.
 * <p>
 * LIMITATION: in memory, per pod. It catches redeliveries within one running consumer (retries,
 * a rebalance that hands the partition back to the same pod). It does NOT survive a restart, and
 * two pods do not share it - after either, an event redelivered from the last committed offset is
 * notified again. Closing that needs a shared store (a table keyed by eventId); this service has
 * none yet.
 */
@Component
public class ProcessedEventIds {

    private final Set<String> seen;

    public ProcessedEventIds(@Value("${notification.dedup.capacity:10000}") int capacity) {
        // Access-ordered LinkedHashMap evicting the eldest entry: a bounded LRU set.
        this.seen = Collections.newSetFromMap(Collections.synchronizedMap(
                new LinkedHashMap<>(16, 0.75f, true) {
                    @Override
                    protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                        return size() > capacity;
                    }
                }));
    }

    /** @return true the first time an id is seen; false for a repeat */
    public boolean markIfNew(String eventId) {
        return seen.add(eventId);
    }

    /** For a notification that failed: let a redelivery try again. */
    public void forget(String eventId) {
        seen.remove(eventId);
    }
}
