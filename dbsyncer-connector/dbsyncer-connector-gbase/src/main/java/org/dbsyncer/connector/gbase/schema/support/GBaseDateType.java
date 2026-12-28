/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.connector.gbase.schema.support;

import org.dbsyncer.sdk.model.Field;
import org.dbsyncer.sdk.schema.support.DateType;
import java.util.Collections;
import java.util.Set;
import java.sql.Date;

/**
 * GBase 8t DATE 类型
 *
 * @author 穿云
 * @version 1.0.0
 * @date 2026-12-25 18:00
 */
public final class GBaseDateType extends DateType {

    @Override
    public Set<String> getSupportedTypeName() {
        return Collections.singleton("DATE");
    }

    @Override
    protected Date merge(Object val, Field field) {
        if (val instanceof java.sql.Date) {
            return (Date) val;
        }
        if (val instanceof java.sql.Timestamp) {
            return new Date(((java.sql.Timestamp) val).getTime());
        }
        if (val instanceof java.util.Date) {
            return new Date(((java.util.Date) val).getTime());
        }
        if (val instanceof java.time.LocalDate) {
            return Date.valueOf((java.time.LocalDate) val);
        }
        if (val instanceof java.time.LocalDateTime) {
            return Date.valueOf(((java.time.LocalDateTime) val).toLocalDate());
        }
        if (val instanceof String) {
            java.sql.Timestamp timestamp = org.dbsyncer.common.util.DateFormatUtil.stringToTimestamp((String) val);
            if (timestamp != null) {
                return new Date(timestamp.getTime());
            }
        }
        return throwUnsupportedException(val, field);
    }
}
