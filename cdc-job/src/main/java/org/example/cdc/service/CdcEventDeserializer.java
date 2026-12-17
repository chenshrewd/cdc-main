package org.example.cdc.service;

import com.ververica.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.util.Collector;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.example.cdc.model.CdcEvent;

import java.io.Serial;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * @BelongsProject: cdc-main
 * @belongsPackage: org.example.cdc.service
 * @Author: shrewd
 * @CreateTime: 2026-03-18   20:34:11
 * @Description: TODO
 * @Version: 1.0
 **/
public class CdcEventDeserializer implements DebeziumDeserializationSchema<CdcEvent> {

    @Serial
    private static final long serialVersionUID = 1L;

    @Override
    public void deserialize(SourceRecord sourceRecord, Collector<CdcEvent> out) {
        Struct value = (Struct) sourceRecord.value();
        if (value == null) {
            return;
        }

        CdcEvent event = new CdcEvent();

        // 提取数据库基础信息
        Struct source = value.getStruct("source");
        event.setDatabase(source.getString("db"));
        event.setTable(source.getString("table"));
        event.setOp(value.getString("op"));

        // 提取变更前数据
        Struct before = value.getStruct("before");
        if (before != null) {
            event.setBefore(structToMap(before));
        }

        // 提取变更后数据
        Struct after = value.getStruct("after");
        if (after != null) {
            event.setAfter(structToMap(after));
        }

        out.collect(event);
    }

    /**
     ◦ 将 Kafka Connect Struct 转为 Map，保留列顺序（LinkedHashMap）

     */
    private Map<String, Object> structToMap(Struct struct) {
        Map<String, Object> map = new LinkedHashMap<>();
        Schema schema = struct.schema();
        for (Field field : schema.fields()) {
            Object val = struct.get(field);
            map.put(field.name(), convertValue(val, field.schema()));
        }
        return map;
    }

    /**
     ◦ 处理 Debezium 逻辑类型到标准 Java/JDBC 类型的转换。

     ◦ Debezium 对 MySQL 的时间类型会使用逻辑类型名标记，实际值是 Long/Integer。

     */
    private Object convertValue(Object value, Schema fieldSchema) {
        if (value == null) {
            return null;
        }

        String schemaName = fieldSchema.name();
        if (schemaName != null) {
            switch (schemaName) {
                case "io.debezium.time.Timestamp":
                    // 毫秒级时间戳 → java.sql.Timestamp
                    if (value instanceof Long longValue) {
                        return new java.sql.Timestamp(longValue);
                    }
                    break;
                case "io.debezium.time.MicroTimestamp":
                    // 微秒级时间戳 → java.sql.Timestamp
                    if (value instanceof Long longValue) {
                        return new java.sql.Timestamp(longValue / 1000);
                    }
                    break;
                case "io.debezium.time.NanoTimestamp":
                    // 纳秒级时间戳 → java.sql.Timestamp
                    if (value instanceof Long longValue) {
                        return new java.sql.Timestamp(longValue / 1_000_000);
                    }
                    break;
                case "io.debezium.time.Date":
                    // 自 epoch 以来的天数 → java.sql.Date
                    if (value instanceof Integer intValue) {
                        return new java.sql.Date(intValue * 86_400_000L);
                    }
                    break;
                case "io.debezium.time.MicroTime":
                case "io.debezium.time.NanoTime":
                    // 微秒/纳秒表示的时间 → java.sql.Time
                    if (value instanceof Long longValue) {
                        long millis = "io.debezium.time.MicroTime".equals(schemaName)
                                ? longValue / 1000
                                : longValue / 1_000_000;
                        return new java.sql.Time(millis);
                    }
                    break;
                case "org.apache.kafka.connect.data.Decimal":
                    // 保持 BigDecimal 类型
                    return value;
                case "io.debezium.time.ZonedTimestamp":
                    // MySQL TIMESTAMP 类型: Debezium 输出 ISO 8601 字符串 → java.sql.Timestamp
                    if (value instanceof String stringValue) {
                        try {
                            Instant instant = Instant.parse(stringValue);
                            return java.sql.Timestamp.from(instant);
                        } catch (DateTimeParseException e) {
                            // 兜底: 尝试无时区格式
                            try {
                                LocalDateTime ldt = LocalDateTime.parse(stringValue,
                                        DateTimeFormatter.ISO_LOCAL_DATE_TIME);
                                return java.sql.Timestamp.valueOf(ldt);
                            } catch (DateTimeParseException e2) {
                                // 原样返回
                                return value;
                            }
                        }
                    }
                    break;
                case "io.debezium.time.ZonedTime":
                    // MySQL TIME 类型变体: ISO 8601 时间字符串
                    if (value instanceof String stringValue) {
                        return java.sql.Time.valueOf(
                                java.time.LocalTime.parse(stringValue.replace("Z", "")));
                    }
                    break;
            }
        }

        // 对于 Struct 类型（嵌套对象），转为字符串
        if (value instanceof Struct) {
            return value.toString();
        }

        // 基本类型: String, Integer, Long, Float, Double, Boolean, byte[] 等
        return value;
    }

    @Override
    public TypeInformation<CdcEvent> getProducedType() {
        return TypeInformation.of(CdcEvent.class);
    }
}