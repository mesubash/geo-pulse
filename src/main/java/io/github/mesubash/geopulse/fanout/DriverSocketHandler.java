package io.github.mesubash.geopulse.fanout;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.ConcurrentWebSocketSessionDecorator;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Keeps the open browser sockets of this instance and pushes every update to all of them. */
@Component
class DriverSocketHandler extends TextWebSocketHandler {

    private static final Logger log = LoggerFactory.getLogger(DriverSocketHandler.class);

    private final Map<String, WebSocketSession> sessions = new ConcurrentHashMap<>();

    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        // raw sessions are not thread-safe for sending; the decorator serializes sends and
        // drops a client that falls >1 MB / 5 s behind instead of blocking everyone
        sessions.put(session.getId(), new ConcurrentWebSocketSessionDecorator(session, 5_000, 1024 * 1024));
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        sessions.remove(session.getId());
    }

    void broadcast(String payload) {
        var message = new TextMessage(payload);
        sessions.values().forEach(s -> {
            try {
                s.sendMessage(message);
            } catch (IOException | IllegalStateException e) {
                log.debug("dropping socket {}: {}", s.getId(), e.getMessage());
                sessions.remove(s.getId());
            }
        });
    }
}
