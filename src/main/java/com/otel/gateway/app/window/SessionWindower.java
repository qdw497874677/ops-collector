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
        private final boolean hasRequest;
        private final boolean hasResponse;

        enum SessionStateType {
            IDLE,
            WAITING_FOR_B,
            MERGED
        }

        SessionState(WindowKey key, Window window, SessionStateType type, long lastUpdateTime) {
            this(key, window, type, lastUpdateTime, false, false);
        }

        SessionState(WindowKey key, Window window, SessionStateType type, long lastUpdateTime,
                     boolean hasRequest, boolean hasResponse) {
            this.key = key;
            this.window = window;
            this.type = type;
            this.lastUpdateTime = lastUpdateTime;
            this.hasRequest = hasRequest;
            this.hasResponse = hasResponse;
        }

        SessionState withWindow(Window newWindow) {
            return new SessionState(this.key, newWindow, this.type, this.lastUpdateTime, this.hasRequest, this.hasResponse);
        }

        SessionState withType(SessionStateType newType) {
            return new SessionState(this.key, this.window, newType, this.lastUpdateTime, this.hasRequest, this.hasResponse);
        }

        SessionState withLastUpdate(long newTime) {
            return new SessionState(this.key, this.window, this.type, newTime, this.hasRequest, this.hasResponse);
        }

        SessionState withWindowAndType(Window newWindow, SessionStateType newType) {
            return new SessionState(this.key, newWindow, newType, this.lastUpdateTime, this.hasRequest, this.hasResponse);
        }

        SessionState withRequestResponse(boolean hasReq, boolean hasResp) {
            return new SessionState(this.key, this.window, this.type, this.lastUpdateTime, hasReq, hasResp);
        }

        boolean isComplete() {
            return hasRequest && hasResponse;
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
     * Starts in IDLE state, transitions to WAITING_FOR_B on first data.
     */
    private Set<Window> handleNewSession(String sessionKey, WindowKey key, DataPoint data) {
        boolean isRequest = isRequest(data);
        boolean isResponse = isResponse(data);

        Window newWindow = createWindow(key, data);
        SessionState.SessionStateType initialState = (isRequest || isResponse) 
            ? SessionState.SessionStateType.WAITING_FOR_B 
            : SessionState.SessionStateType.IDLE;
        
        SessionState newState = new SessionState(
            key,
            newWindow,
            initialState,
            data.getTimestamp(),
            isRequest,
            isResponse
        );

        sessions.put(sessionKey, newState);

        return Collections.singleton(newWindow);
    }

    /**
     * Handles data point for an existing session.
     * Implements A+B→C logic by tracking request/response arrival.
     */
    private Set<Window> handleExistingSession(String sessionKey, SessionState state, DataPoint data) {
        final Window[] resultWindow = new Window[1];
        
        sessions.compute(sessionKey, (key, currentState) -> {
            if (currentState == null) {
                return null;
            }

            Window existingWindow = currentState.window;
            
            synchronized (existingWindow.getDataPoints()) {
                existingWindow.getDataPoints().add(data);
            }

            boolean isRequest = isRequest(data);
            boolean isResponse = isResponse(data);
            boolean newHasRequest = currentState.hasRequest || isRequest;
            boolean newHasResponse = currentState.hasResponse || isResponse;

            SessionState updatedState = currentState.withLastUpdate(data.getTimestamp())
                    .withRequestResponse(newHasRequest, newHasResponse);

            if (currentState.type == SessionState.SessionStateType.IDLE) {
                if (isRequest || isResponse) {
                    updatedState = updatedState.withType(SessionState.SessionStateType.WAITING_FOR_B);
                }
            }

            if (currentState.type == SessionState.SessionStateType.WAITING_FOR_B) {
                if (updatedState.isComplete()) {
                    updatedState = updatedState.withType(SessionState.SessionStateType.MERGED);
                    existingWindow.setWindowType(WindowType.SESSION_MERGED);
                    resultWindow[0] = existingWindow;
                    return updatedState;
                }
            }

            resultWindow[0] = existingWindow;
            return updatedState;
        });

        return Collections.singleton(resultWindow[0]);
    }

    /**
     * Creates a new window for a data point.
     * Thread-safe: synchronizes data point addition.
     */
    private Window createWindow(WindowKey key, DataPoint data) {
        Window window = new Window(key, data.getTimestamp(), null);
        synchronized (window.getDataPoints()) {
            window.getDataPoints().add(data);
        }
        return window;
    }

    /**
     * Checks if data point represents a request event.
     */
    private boolean isRequest(DataPoint data) {
        Map<String, String> attrs = data.getAttributes();
        if (attrs == null) {
            return false;
        }
        String eventType = attrs.get("type");
        return "request".equals(eventType);
    }

    /**
     * Checks if data point represents a response event.
     */
    private boolean isResponse(DataPoint data) {
        Map<String, String> attrs = data.getAttributes();
        if (attrs == null) {
            return false;
        }
        String eventType = attrs.get("type");
        return "response".equals(eventType);
    }

    /**
     * Removes session from tracking after trigger.
     *
     * @param sessionKey the session key to remove
     * @return the session state before removal, or null if not found
     */
    public SessionState removeSession(String sessionKey) {
        return sessions.remove(sessionKey);
    }

    /**
     * Triggers window for a session, setting appropriate window type.
     * Returns the window to be emitted and removes the session.
     *
     * @param sessionKey the session key to trigger
     * @param currentWatermark current watermark for timeout check
     * @return the triggered window with WindowType set, or null if session not found or not ready
     */
    public Window triggerWindow(String sessionKey, long currentWatermark) {
        SessionState state = sessions.get(sessionKey);
        if (state == null) {
            return null;
        }

        if (!shouldTrigger(state.window, currentWatermark)) {
            return null;
        }

        Window windowToEmit = state.window;

        if (state.type == SessionState.SessionStateType.MERGED) {
            windowToEmit.setWindowType(WindowType.SESSION_MERGED);
        } else {
            windowToEmit.setWindowType(WindowType.SESSION_PARTIAL);
        }

        removeSession(sessionKey);
        return windowToEmit;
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
