package com.otel.gateway.app.window;

import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.Window;
import com.otel.gateway.domain.model.WindowKey;
import com.otel.gateway.domain.model.WindowType;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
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
public class SessionWindower implements IWindower<Window> {

    /** 会话间隔时长. */
    private final Duration sessionGap;
    /** 最大会话时长. */
    private final Duration maxDuration;
    /** 会话状态映射表. */
    private final ConcurrentHashMap<String, SessionState> sessions;
    /** 水位线. */
    private final Watermark watermark;

    /**
     * 会话状态跟踪用于A+B→C合并逻辑。
     */
    private static class SessionState {
        /** 窗口键. */
        private final WindowKey key;
        /** 窗口实例. */
        private final Window window;
        /** 状态类型. */
        private final SessionStateType type;
        /** 最后更新时间. */
        private final long lastUpdateTime;
        /** 是否包含请求. */
        private final boolean hasRequest;
        /** 是否包含响应. */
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

        SessionState withWindowAndRequestResponse(Window newWindow, boolean hasReq, boolean hasResp, long lastUpdate) {
            return new SessionState(this.key, newWindow, this.type, lastUpdate, hasReq, hasResp);
        }

        boolean isComplete() {
            return hasRequest && hasResponse;
        }
    }

    /**
     * Constructs a SessionWindower with specified session gap duration.
     *
     * @param sessionGap the maximum gap between events in a session
     * @param maxDuration the maximum duration a session can be active
     * @param watermark the watermark for late data handling
     */
    public SessionWindower(Duration sessionGap, Duration maxDuration, Watermark watermark) {
        if (sessionGap == null || sessionGap.isNegative() || sessionGap.isZero()) {
            throw new IllegalArgumentException("sessionGap must be positive");
        }
        if (maxDuration == null || maxDuration.isNegative() || maxDuration.isZero()) {
            throw new IllegalArgumentException("maxDuration must be positive");
        }
        if (watermark == null) {
            throw new IllegalArgumentException("watermark cannot be null");
        }
        this.sessionGap = sessionGap;
        this.maxDuration = maxDuration;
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
        
        final Window[] resultWindow = new Window[1];
        final boolean[] isNewSession = new boolean[1];
        
        sessions.compute(sessionKey, (k, currentState) -> {
            if (currentState == null) {
                isNewSession[0] = true;
                boolean isRequest = isRequest(data);
                boolean isResponse = isResponse(data);
                
                Window newWindow = createWindow(key, data);
                SessionState.SessionStateType initialState = (isRequest || isResponse) 
                    ? SessionState.SessionStateType.WAITING_FOR_B 
                    : SessionState.SessionStateType.IDLE;
                    
                resultWindow[0] = newWindow;
                return new SessionState(key, newWindow, initialState, data.getTimestamp(), isRequest, isResponse);
            }
            
            isNewSession[0] = false;
            Window existingWindow = currentState.window;
            Window updatedWindow = existingWindow.withAddedDataPoint(data);
            resultWindow[0] = updatedWindow;

            boolean isRequest = isRequest(data);
            boolean isResponse = isResponse(data);
            boolean newHasRequest = currentState.hasRequest || isRequest;
            boolean newHasResponse = currentState.hasResponse || isResponse;

            SessionState updatedState = currentState.withWindowAndRequestResponse(
                    updatedWindow, newHasRequest, newHasResponse, data.getTimestamp());
            
            if (currentState.type == SessionState.SessionStateType.IDLE) {
                if (isRequest || isResponse) {
                    updatedState = updatedState.withType(SessionState.SessionStateType.WAITING_FOR_B);
                }
            }
            
            if (currentState.type == SessionState.SessionStateType.WAITING_FOR_B) {
                if (updatedState.isComplete()) {
                    updatedState = updatedState.withType(SessionState.SessionStateType.MERGED);
                    updatedWindow = updatedWindow.withWindowType(WindowType.SESSION_MERGED);
                    updatedState = updatedState.withWindow(updatedWindow);
                    resultWindow[0] = updatedWindow;
                }
            }

            return updatedState;
        });
        
        return Collections.singleton(resultWindow[0]);
    }

    @Override
    public boolean shouldTrigger(Window window, long currentWatermark) {
        if (window == null) {
            return false;
        }

        long lastUpdate = window.getLastUpdateTime();
        long timeSinceLastUpdate = currentWatermark - lastUpdate;

        boolean gapExpired = timeSinceLastUpdate >= sessionGap.toMillis();
        
        long startTime = window.getStartTime();
        long windowDuration = currentWatermark - startTime;
        boolean maxDurationExceeded = windowDuration >= maxDuration.toMillis();

        return gapExpired || maxDurationExceeded;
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

        List<DataPoint> mergedPoints = new ArrayList<>(
            w1.getDataPoints().size() + w2.getDataPoints().size()
        );
        mergedPoints.addAll(w1.getDataPoints());
        mergedPoints.addAll(w2.getDataPoints());

        return new Window(mergedKey, startTime, mergedPoints, WindowType.SESSION);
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
     * Creates a new window for a data point.
     */
    private Window createWindow(WindowKey key, DataPoint data) {
        List<DataPoint> points = new ArrayList<>();
        points.add(data);
        return new Window(key, data.getTimestamp(), points, WindowType.SESSION);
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
     * Removes session from tracking.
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
        final Window[] resultWindow = new Window[1];
        
        sessions.compute(sessionKey, (k, currentState) -> {
            if (currentState == null) {
                return null;
            }
            
            if (!shouldTrigger(currentState.window, currentWatermark)) {
                return currentState;
            }
            
            Window windowToEmit = currentState.window;

            WindowType type = (currentState.type == SessionState.SessionStateType.MERGED)
                ? WindowType.SESSION_MERGED
                : WindowType.SESSION_PARTIAL;
            windowToEmit = windowToEmit.withWindowType(type);

            resultWindow[0] = windowToEmit;
            return null;
        });
        
        return resultWindow[0];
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
     * Gets the maximum session duration.
     *
     * @return max session duration
     */
    public Duration getMaxDuration() {
        return maxDuration;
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
