package com.bytehonor.sdk.repository.redis.config;

import java.io.Serializable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.AutoConfigureBefore;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.data.redis.autoconfigure.DataRedisAutoConfiguration;
import org.springframework.boot.data.redis.autoconfigure.DataRedisProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisOperations;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.serializer.GenericJacksonJsonRedisSerializer;
import org.springframework.data.redis.serializer.StringRedisSerializer;

import com.bytehonor.sdk.repository.redis.dao.RedisLettuceDao;
import com.bytehonor.sdk.repository.redis.service.RedisCacheService;

/**
 * @author lijianqiang
 *
 */
@Configuration
@ConditionalOnClass({ RedisOperations.class, DataRedisProperties.class })
@AutoConfigureBefore(DataRedisAutoConfiguration.class)
public class RedisRepositorySdkConfiguration {

    private static final Logger LOG = LoggerFactory.getLogger(RedisRepositorySdkConfiguration.class);

    @Bean
    RedisTemplate<String, Serializable> redisTemplate(LettuceConnectionFactory connectionFactory) {
        LOG.info("[Bytehonor] RedisTemplate");
        RedisTemplate<String, Serializable> template = new RedisTemplate<String, Serializable>();
        StringRedisSerializer serializer = new StringRedisSerializer();
        template.setKeySerializer(serializer);
        template.setValueSerializer(GenericJacksonJsonRedisSerializer.builder()
                .enableUnsafeDefaultTyping()
                .build());
        template.setHashKeySerializer(serializer);
        template.setHashValueSerializer(serializer);
        template.setConnectionFactory(connectionFactory);
        return template;
    }

    @ConditionalOnMissingBean(RedisLettuceDao.class)
    @Bean
    RedisLettuceDao redisLettuceDao(RedisTemplate<String, Serializable> redisTemplate) {
        LOG.info("[Bytehonor] RedisLettuceDao");
        return new RedisLettuceDao(redisTemplate);
    }

    @ConditionalOnMissingBean(RedisCacheService.class)
    @Bean
    RedisCacheService redisCacheService(RedisLettuceDao redisLettuceDao) {
        LOG.info("[Bytehonor] RedisCacheService");
        return new RedisCacheService(redisLettuceDao);
    }
}
