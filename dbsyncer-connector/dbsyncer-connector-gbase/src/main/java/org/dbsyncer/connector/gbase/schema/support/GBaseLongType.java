/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.connector.gbase.schema.support;

import org.dbsyncer.sdk.model.Field;
import org.dbsyncer.sdk.schema.support.LongType;

import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * GBase 8t BIGINT / BIGSERIAL 类型
 *
 * @author 穿云
 * @version 1.0.0
 * @date 2026-12-25 18:00
 */
public final class GBaseLongType extends LongType {

    @Override
    public Set<String> getSupportedTypeName() {
        return Arrays.stream(TypeEnum.values()).map(TypeEnum::name).collect(Collectors.toSet());
    }

    @Override
    protected Long merge(Object val, Field field) {
        if (val instanceof Number) {
            return ((Number) val).longValue();
        }
        if (val instanceof Boolean) {
            return (Boolean) val ? 1L : 0L;
        }
        if (val instanceof String) {
            return Long.valueOf(((String) val).trim());
        }
        return throwUnsupportedException(val, field);
    }

    private enum TypeEnum {
        BIGINT,
        BIGSERIAL,
        SERIAL8,
        INT8
    }
}
