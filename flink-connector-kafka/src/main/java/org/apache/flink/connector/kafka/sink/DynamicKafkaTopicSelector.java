package org.apache.flink.connector.kafka.sink;

import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/**
 * DynamicKafkaTopicSelector is a topic selector that selects the topic based on the value of
 * RowData
 */
public class DynamicKafkaTopicSelector implements TopicSelector<RowData>, Serializable {

    private static final long serialVersionUID = 1L;

    private static final Logger LOG = LoggerFactory.getLogger(DynamicKafkaTopicSelector.class);
    private final Properties properties;
    private final Integer dynamicTopicFiledIndex;
    private transient volatile Cache<String, Boolean> topicExistsCache;
    private transient volatile AdminClient adminClient;

    public DynamicKafkaTopicSelector(Properties properties, Integer dynamicTopicFiledIndex) {
        this.dynamicTopicFiledIndex = dynamicTopicFiledIndex;
        this.properties = properties;
        initAdminClient(properties);
        initTopicCache();
    }

    @Override
    public String apply(RowData element) {
        if (dynamicTopicFiledIndex != null) {
            Optional<StringData> targetTopic =
                    Optional.ofNullable(element.getString(dynamicTopicFiledIndex));
            if (targetTopic.isPresent() && topicExists(targetTopic.get().toString())) {
                return targetTopic.get().toString();
            }
        }
        return null;
    }

    private boolean topicExists(String topic) {
        if (topicExistsCache == null) {
            synchronized (this) {
                if (topicExistsCache == null) {
                    initTopicCache();
                }
            }
        }

        if (adminClient == null) {
            synchronized (this) {
                if (adminClient == null) {
                    initAdminClient(properties);
                }
            }
        }

        try {
            // check cache first
            Boolean exists = topicExistsCache.getIfPresent(topic);
            if (exists != null) {
                return exists;
            }

            synchronized (topic.intern()) {
                // double check topic if exist
                exists = topicExistsCache.getIfPresent(topic);
                if (exists != null) {
                    return exists;
                }

                // check topic for admin client
                exists = checkTopicExists(topic);
                topicExistsCache.put(topic, exists);
                return exists;
            }
        } catch (Exception e) {
            // if get it failed, return false
            LOG.warn("Failed to check topic {} existence: {}", topic, e.getMessage());
            topicExistsCache.put(topic, false);
            return false;
        }
    }

    private boolean checkTopicExists(String topic) {
        try {
            DescribeTopicsResult result =
                    adminClient.describeTopics(java.util.Collections.singletonList(topic));
            return result.topicNameValues().get(topic).get() != null;
        } catch (Exception e) {
            // 处理Kafka相关异常
            LOG.warn("Kafka admin client error checking topic {}: {}", topic, e);
            return false;
        }
    }

    private void initTopicCache() {
        this.topicExistsCache =
                CacheBuilder.newBuilder()
                        .maximumSize(1024)
                        .expireAfterWrite(60, TimeUnit.MINUTES)
                        .removalListener(
                                notification ->
                                        LOG.info(
                                                "Dynamic Kafka Record Topic cache removed:{}, reason: {}",
                                                notification.getKey(),
                                                notification.getCause()))
                        .build();
    }

    private void initAdminClient(Properties properties) {
        this.adminClient = AdminClient.create(properties);
    }
}
