/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.connector.gbase.schema.support;

import org.dbsyncer.sdk.model.Field;
import org.dbsyncer.sdk.schema.support.TimestampType;
import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;
import java.sql.Timestamp;

/**
 * GBase 8t DATETIME 类型
 *
 * @author 穿云
 * @version 1.0.0
 * @date 2026-12-25 18:00
 */
public final class GBaseTimestampType extends TimestampType {

    @Override
    public Set<String> getSupportedTypeName() {
        return Arrays.stream(TypeEnum.values()).map(TypeEnum::name).collect(Collectors.toSet());
    }

    @Override
    protected Timestamp merge(Object val, Field field) {
        if (val instanceof java.sql.Timestamp) {
            return (Timestamp) val;
        }
        if (val instanceof java.util.Date) {
            return new Timestamp(((java.util.Date) val).getTime());
        }
        if (val instanceof java.time.LocalDateTime) {
            return Timestamp.valueOf((java.time.LocalDateTime) val);
        }
        if (val instanceof java.time.LocalDate) {
            return Timestamp.valueOf(((java.time.LocalDate) val).atStartOfDay());
        }
        if (val instanceof String) {
            java.sql.Timestamp timestamp = org.dbsyncer.common.util.DateFormatUtil.stringToTimestamp((String) val);
            if (timestamp != null) {
                return timestamp;
            }
        }
        return throwUnsupportedException(val, field);
    }

    private enum TypeEnum {
        DATETIME,
        TIMESTAMP
    }
}
