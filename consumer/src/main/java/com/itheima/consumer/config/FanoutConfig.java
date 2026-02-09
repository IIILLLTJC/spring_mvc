package com.itheima.consumer.config;

import com.rabbitmq.client.AMQP;
import org.springframework.amqp.core.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class FanoutConfig {

    //声明交换机
    @Bean
    public FanoutExchange  fanoutExchange() {
        //return ExchangeBuilder.fanoutExchange("market.fanout").build();
        return new FanoutExchange("market.fanout");
    }

    //声明队列
    @Bean
    public Queue fanoutQueue1() {
        //return ExchangeBuilder.fanoutExchange("market.fanout").build();
        return QueueBuilder.durable("fanout.queue1").build();
        //return new Queue("fanout.queue1");
    }

    @Bean
    public Queue fanoutQueue2() {
        //return ExchangeBuilder.fanoutExchange("market.fanout").build();
        return new Queue("fanout.queue2");
    }

    @Bean
    public Binding fanoutBinding1(Queue fanoutQueue1, FanoutExchange fanoutExchange) {
        return BindingBuilder.bind(fanoutQueue1).to(fanoutExchange);
    }

    @Bean
    public Binding fanoutBinding2(Queue fanoutQueue2, FanoutExchange fanoutExchange) {
        return BindingBuilder.bind(fanoutQueue2).to(fanoutExchange);
    }
}
