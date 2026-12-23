package com.darshanpc.notificationservice.service;

import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * Remembers recently sent emails, because Kafka can deliver an event more than once.
 * Kept in memory: a repeat delivered right after a restart can still send a second email.
 */
@Component
public class SentEmailLog {
    private static final int MAX_ENTRIES = 10_000;

    private final Set<String> sent = Collections.synchronizedSet(
            Collections.newSetFromMap(new LinkedHashMap<>() {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                    return size() > MAX_ENTRIES;
                }
            }));

    public boolean alreadySent(String key) {
        return sent.contains(key);
    }

    public void markSent(String key) {
        sent.add(key);
    }
}
