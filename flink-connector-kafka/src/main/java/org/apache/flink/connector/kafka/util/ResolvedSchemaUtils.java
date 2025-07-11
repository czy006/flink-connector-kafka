package org.apache.flink.connector.kafka.util;

import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.factories.DynamicTableFactory;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Optional;

/** ResolvedSchema Get Sink/Source filed index */
public class ResolvedSchemaUtils {

    private static final Logger LOG = LoggerFactory.getLogger(ResolvedSchemaUtils.class);

    public static Integer getDynamicTopicFiledIndex(
            DynamicTableFactory.Context context, String dynamicTopicFiled) {
        if (dynamicTopicFiled != null) {
            ResolvedSchema schema = context.getCatalogTable().getResolvedSchema();
            Optional<Column> schemaColumn = schema.getColumn(dynamicTopicFiled);
            if (schemaColumn.isPresent()) {
                String dynamicTopicFiledName = schemaColumn.get().getName();
                Integer dynamicTopicFiledIndex =
                        ResolvedSchemaUtils.getFieldIndex(schema, dynamicTopicFiledName);
                LOG.info(
                        "Using Kafka DYNAMIC Topic filed in Kafka name {}. index",
                        dynamicTopicFiledIndex);
                return dynamicTopicFiledIndex;
            }
            throw new IllegalArgumentException(
                    "Can't find DYNAMIC_TOPIC_SOURCE_FIELD in " + "Column:  " + dynamicTopicFiled);
        } else {
            return null;
        }
    }

    public static Integer getFieldIndex(ResolvedSchema schema, String fieldName) {
        List<Column> columns = schema.getColumns();
        for (int i = 0; i < columns.size(); i++) {
            Column column = columns.get(i);
            if (column.getName().equals(fieldName)) {
                return i;
            }
        }
        throw new RuntimeException("Can't find field with Index name " + fieldName);
    }
}
