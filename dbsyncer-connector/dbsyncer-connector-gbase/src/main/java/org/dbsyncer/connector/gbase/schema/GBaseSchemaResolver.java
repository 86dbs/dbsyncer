/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.connector.gbase.schema;

import org.dbsyncer.connector.gbase.GBaseException;
import org.dbsyncer.connector.gbase.schema.support.GBaseBooleanType;
import org.dbsyncer.connector.gbase.schema.support.GBaseBytesType;
import org.dbsyncer.connector.gbase.schema.support.GBaseDateType;
import org.dbsyncer.connector.gbase.schema.support.GBaseDecimalType;
import org.dbsyncer.connector.gbase.schema.support.GBaseDoubleType;
import org.dbsyncer.connector.gbase.schema.support.GBaseFloatType;
import org.dbsyncer.connector.gbase.schema.support.GBaseIntType;
import org.dbsyncer.connector.gbase.schema.support.GBaseLongType;
import org.dbsyncer.connector.gbase.schema.support.GBaseShortType;
import org.dbsyncer.connector.gbase.schema.support.GBaseStringType;
import org.dbsyncer.connector.gbase.schema.support.GBaseTimeType;
import org.dbsyncer.connector.gbase.schema.support.GBaseTimestampType;
import org.dbsyncer.sdk.model.Field;
import org.dbsyncer.sdk.schema.AbstractDatabaseSchemaResolver;
import org.dbsyncer.sdk.schema.DataType;

import java.util.Locale;
import java.util.Map;
import java.util.stream.Stream;

/**
 * GBase 8t（Informix 系）数据类型解析器
 *
 * @author 穿云
 * @version 1.0.0
 * @date 2026-12-25 18:00
 */
public final class GBaseSchemaResolver extends AbstractDatabaseSchemaResolver {

    /**
     * 归一化 JDBC 驱动返回的 TYPE_NAME：去掉精度/长度括号及首尾空格，统一大写。
     * Informix 驱动在自定义类型（DISTINCT）下可能返回数据源名，这里按常见数据类型映射兜底。
     */
    public static String normalizeTypeName(String typeName) {
        if (typeName == null) {
            return null;
        }
        String normalized = typeName.trim().toUpperCase(Locale.ROOT);
        int parenIndex = normalized.indexOf('(');
        if (parenIndex > 0) {
            normalized = normalized.substring(0, parenIndex).trim();
        }
        // Informix 的 DATETIME YEAR TO FRACTION / INTERVAL DAY TO SECOND 等精度限定类型统一归到基础类型
        if (normalized.startsWith("DATETIME ") || normalized.startsWith("INTERVAL ")) {
            return normalized.substring(0, normalized.indexOf(' '));
        }
        return normalized;
    }

    @Override
    protected DataType getDataType(Map<String, DataType> mapping, Field field) {
        if (field == null) {
            return null;
        }
        DataType dataType = mapping.get(field.getTypeName());
        if (dataType == null) {
            dataType = mapping.get(normalizeTypeName(field.getTypeName()));
        }
        return dataType;
    }

    @Override
    protected void initDataTypeMapping(Map<String, DataType> mapping) {
        Stream.of(
                        new GBaseStringType(),
                        new GBaseBytesType(),
                        new GBaseBooleanType(),
                        new GBaseShortType(),
                        new GBaseIntType(),
                        new GBaseLongType(),
                        new GBaseFloatType(),
                        new GBaseDoubleType(),
                        new GBaseDecimalType(),
                        new GBaseDateType(),
                        new GBaseTimeType(),
                        new GBaseTimestampType())
                .forEach(t -> t.getSupportedTypeName().forEach(typeName -> {
                    if (mapping.containsKey(typeName)) {
                        throw new GBaseException("Duplicate type name: " + typeName);
                    }
                    mapping.put(typeName, t);
                }));
    }
}
