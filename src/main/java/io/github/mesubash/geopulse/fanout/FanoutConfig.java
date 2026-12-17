package io.github.mesubash.geopulse.fanout;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;

import java.nio.charset.StandardCharsets;

@Configuration
@EnableWebSocket
class FanoutConfig implements WebSocketConfigurer {

    private final DriverSocketHandler socketHandler;

    FanoutConfig(DriverSocketHandler socketHandler) {
        this.socketHandler = socketHandler;
    }

    @Override
    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        registry.addHandler(socketHandler, "/ws/drivers");
    }

    // Redis channel -> every WebSocket of this instance
    @Bean
    RedisMessageListenerContainer driverUpdatesSubscriber(RedisConnectionFactory connectionFactory) {
        var container = new RedisMessageListenerContainer();
        container.setConnectionFactory(connectionFactory);
        container.addMessageListener(
                (message, pattern) -> socketHandler.broadcast(new String(message.getBody(), StandardCharsets.UTF_8)),
                new ChannelTopic(FanoutListener.CHANNEL));
        return container;
    }
}
