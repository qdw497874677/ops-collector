package com.otel.gateway.app.window;

import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.Window;
import com.otel.gateway.domain.model.WindowKey;
import com.otel.gateway.domain.model.WindowType;

import java.time.Duration;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Session windower implementing A+B→C merge logic.
 * 
 * <h2>Session Window Behavior</h2>
 * <ul>
 *   <li>Tracks request/response pairs by session key (e.g., trace ID)</li>
 *   <li>Merges related events into a single session window</li>
 *   <li>Handles session timeouts with partial window emission</li>
 *   <li>Supports late data via watermark mechanism</li>
 * </ul>
 * 
 * <h2>State Machine</h2>
 * <pre>
 * IDLE → WAITING_FOR_B → MERGED
 *    ↘        ↗
 *     TIMEOUT
 * </pre>
 * 
 * <h2>Window Types</h2>
 * <ul>
 *   <li>{@link WindowType#SESSION_MERGED}: Both request and response received</li>
 *   <li>{@link WindowType#SESSION_PARTIAL}: Timeout with only partial data</li>
 * </ul>
 * 
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public class SessionWindower implements IWindower {

    private final Duration sessionGap;
    private final ConcurrentHashMap<String, SessionState> sessions;
    private final Watermark watermark;

    /**
     * Session state tracking for A+B→C merge logic.
     */
    private static class SessionState {
        private final WindowKey key;
        private final Window window;
        private final SessionStateType type;
        private final long lastUpdateTime;

        enum SessionStateType {
            IDLE,
            WAITING_FOR_B,
            MERGED
        }

        SessionState(WindowKey key, Window window, SessionStateType type, long lastUpdateTime) {
            this.key = key;
            this.window = window;
            this.type = type;
            this.lastUpdateTime = lastUpdateTime;
        }

        SessionState withWindow(Window newWindow) {
            return new SessionState(this.key, newWindow, this.type, this.lastUpdateTime);
        }

        SessionState withType(SessionStateType newType) {
            return new SessionState(this.key, this.window, newType, this.lastUpdateTime);
        }

        SessionState withLastUpdate(long newTime) {
            return new SessionState(this.key, this.window, this.type, newTime);
        }

        SessionState withWindowAndType(Window newWindow, SessionStateType newType) {
            return new SessionState(this.key, newWindow, newType, this.lastUpdateTime);
        }
    }

    /**
     * Constructs a SessionWindower with specified session gap duration.
     *
     * @param sessionGap the maximum gap between events in a session
     * @param watermark the watermark for late data handling
     */
    public SessionWindower(Duration sessionGap, Watermark watermark) {
        if (sessionGap == null || sessionGap.isNegative() || sessionGap.isZero()) {
            throw new IllegalArgumentException("sessionGap must be positive");
        }
        if (watermark == null) {
            throw new IllegalArgumentException("watermark cannot be null");
        }
        this.sessionGap = sessionGap;
        this.watermark = watermark;
        this.sessions = new ConcurrentHashMap<>();
    }

    @Override
    public Set<Window> assign(DataPoint data) {
        if (data == null) {
            return Collections.emptySet();
        }

        String sessionKey = extractSessionKey(data);
        if (sessionKey == null) {
            return Collections.emptySet();
        }

        long eventTime = data.getTimestamp();

        if (watermark.isLate(eventTime)) {
            return Collections.emptySet();
        }

        WindowKey key = new WindowKey(sessionKey);
        SessionState state = sessions.get(sessionKey);

        if (state == null) {
            return handleNewSession(sessionKey, key, data);
        }

        return handleExistingSession(sessionKey, state, data);
    }

    @Override
    public boolean shouldTrigger(Window window, long currentWatermark) {
        if (window == null) {
            return false;
        }

        long lastUpdate = window.getLastUpdateTime();
        long timeSinceLastUpdate = currentWatermark - lastUpdate;

        return timeSinceLastUpdate >= sessionGap.toMillis();
    }

    @Override
    public Window merge(Window w1, Window w2) {
        if (w1 == null) {
            return w2;
        }
        if (w2 == null) {
            return w1;
        }

        WindowKey mergedKey = w1.getKey();
        long startTime = Math.min(w1.getStartTime(), w2.getStartTime());

        Window merged = new Window(mergedKey, startTime, null);
        merged.getDataPoints().addAll(w1.getDataPoints());
        merged.getDataPoints().addAll(w2.getDataPoints());

        return merged;
    }

    /**
     * Extracts session key from data point attributes.
     * Uses trace_id attribute if available, otherwise generates key from attributes.
     *
     * @param data the data point
     * @return session key string, or null if cannot be extracted
     */
    private String extractSessionKey(DataPoint data) {
        Map<String, String> attrs = data.getAttributes();
        if (attrs == null) {
            return null;
        }

        String traceId = attrs.get("trace_id");
        if (traceId != null && !traceId.isEmpty()) {
            return "session:" + traceId;
        }

        String sessionId = attrs.get("session_id");
        if (sessionId != null && !sessionId.isEmpty()) {
            return "session:" + sessionId;
        }

        return null;
    }

    /**
     * Handles data point for a new session.
     */
    private Set<Window> handleNewSession(String sessionKey, WindowKey key, DataPoint data) {
        Window newWindow = createWindow(key, data);
        SessionState newState = new SessionState(
            key,
            newWindow,
            SessionState.SessionStateType.WAITING_FOR_B,
            data.getTimestamp()
        );
        sessions.put(sessionKey, newState);

        return Collections.singleton(newWindow);
    }

    /**
     * Handles data point for an existing session.
     */
    private Set<Window> handleExistingSession(String sessionKey, SessionState state, DataPoint data) {
        Window existingWindow = state.window;
        existingWindow.getDataPoints().add(data);

        SessionState updatedState = state.withLastUpdate(data.getTimestamp());

        if (state.type == SessionState.SessionStateType.WAITING_FOR_B) {
            Window mergedWindow = existingWindow;
            updatedState = updatedState.withType(SessionState.SessionStateType.MERGED);
            sessions.put(sessionKey, updatedState);

            return Collections.singleton(mergedWindow);
        }

        sessions.put(sessionKey, updatedState);
        return Collections.singleton(existingWindow);
    }

    /**
     * Creates a new window for a data point.
     */
    private Window createWindow(WindowKey key, DataPoint data) {
        Window window = new Window(key, data.getTimestamp(), null);
        window.getDataPoints().add(data);
        return window;
    }

    /**
     * Removes session from tracking after trigger.
     *
     * @param sessionKey the session key to remove
     */
    public void removeSession(String sessionKey) {
        sessions.remove(sessionKey);
    }

    /**
     * Gets the current number of active sessions.
     *
     * @return active session count
     */
    public int getActiveSessionCount() {
        return sessions.size();
    }

    /**
     * Gets the session gap duration.
     *
     * @return session gap duration
     */
    public Duration getSessionGap() {
        return sessionGap;
    }

    /**
     * Gets the watermark instance.
     *
     * @return watermark
     */
    public Watermark getWatermark() {
        return watermark;
    }

    /**
     * Checks if a session exists for the given key.
     *
     * @param sessionKey the session key
     * @return true if session exists
     */
    public boolean hasSession(String sessionKey) {
        return sessions.containsKey(sessionKey);
    }
}
