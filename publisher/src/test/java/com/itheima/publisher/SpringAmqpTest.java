package com.itheima.publisher;

import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.util.concurrent.ListenableFutureCallback;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;


@SpringBootTest
@Slf4j
class SpringAmqpTest {

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Test
    public void testSimpleQueue() {
        String queueName = "simple.queue";
        String message = "hi,=========,rabbitmq";
        rabbitTemplate.convertAndSend(queueName, message);
    }

    @Test
    public void testWorkQueue() throws InterruptedException {
        String queueName = "work.queue";
        String message = "hi,=========,rabbitmq****";
        for (int i = 0; i < 50; i++) {
            rabbitTemplate.convertAndSend(queueName, message + i);
            Thread.sleep(20);
        }
    }

    @Test
    public void testFanoutQueue() {
        //exchange名称
        String exchangeName = "market.fanout";
        String message = "冬天春天spring";
        rabbitTemplate.convertAndSend(exchangeName, "", message);
    }

    @Test
    public void testDirectQueue() {
        //exchange名称
        String exchangeName = "market.direct";
        String message = "direct exchange";
        rabbitTemplate.convertAndSend(exchangeName, "yellow", message);
    }

    @Test
    public void testTopicQueue() {
        //exchange名称
        String exchangeName = "market.topic";
        String message = "几个方案，同意打进去的举手，同意不进去的举手，同意绕进去的举手，好，我不进去";
        rabbitTemplate.convertAndSend(exchangeName, "china..news", message);
    }

    @Test
    public void testSendMap() throws InterruptedException {
        // 准备消息
        Map<String, Object> msg = new HashMap<>();
        msg.put("name", "流量");
        msg.put("age", 21);
        // 发送消息
        rabbitTemplate.convertAndSend("object.queue", msg);
    }


    @Test
    public void testConfirmCallback() {
        CorrelationData cd = new CorrelationData(UUID.randomUUID().toString());
        cd.getFuture().addCallback(new ListenableFutureCallback<CorrelationData.Confirm>() {
            @Override
            public void onFailure(Throwable ex) {
                // 2.1.Future发生异常时的处理逻辑，基本不会触发
                log.error("send message fail", ex);
            }

            @Override
            public void onSuccess(CorrelationData.Confirm result) {
                if(result.isAck()){
                    log.debug("收到ConfirmCallback ack，消息发送成功！");
                }else {
                    log.error("send message fail，收到nack,reason:{}", result.getReason());
                }
            }
        });
        //exchange名称
        String exchangeName = "market.direct";
        String message = "direct exchange";
        rabbitTemplate.convertAndSend(exchangeName, "yellow", message, cd);
    }


    @Test
    public void testSendMessage() {
        //1.自定义构建消息
        Message message = MessageBuilder.withBody("WOS圣诞节老公回家路上".getBytes(StandardCharsets.UTF_8))
                .setDeliveryMode(MessageDeliveryMode.NON_PERSISTENT)
                .build();
        String exchangeName = "lazy.queue";
        //2.发送消息
        for (int i = 1; i <= 999999; i++) {
            rabbitTemplate.convertAndSend(exchangeName, message);
        }
    }

    @Test
    public void testSendDelayedMessage() {
        String exchangeName = "normal.direct";
        rabbitTemplate.convertAndSend(exchangeName, "hi","我是延迟消息",message ->{
            message.getMessageProperties().setExpiration("10000");
            return message;
        });
    }

    @Test
    public void testPublisherDelayMessage() {
        String exchangeName = "delay.direct";
        rabbitTemplate.convertAndSend(exchangeName, "delay","我是插件延迟消息",message ->{
            //message.getMessageProperties().setExpiration("10000");
            message.getMessageProperties().setDelay(10000);
            return message;
        });
    }
}
