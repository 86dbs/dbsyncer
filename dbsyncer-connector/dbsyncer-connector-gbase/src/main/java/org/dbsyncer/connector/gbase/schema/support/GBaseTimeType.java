/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.connector.gbase.schema.support;

import org.dbsyncer.sdk.model.Field;
import org.dbsyncer.sdk.schema.support.TimeType;
import java.util.Collections;
import java.util.Set;
import java.sql.Time;

/**
 * GBase 8t DATETIME / INTERVAL 时间类型
 *
 * @author 穿云
 * @version 1.0.0
 * @date 2026-12-25 18:00
 */
public final class GBaseTimeType extends TimeType {

    @Override
    public Set<String> getSupportedTypeName() {
        return Collections.singleton("TIME");
    }

    @Override
    protected Time merge(Object val, Field field) {
        if (val instanceof java.sql.Time) {
            return (Time) val;
        }
        if (val instanceof java.util.Date) {
            return new Time(((java.util.Date) val).getTime());
        }
        if (val instanceof java.time.LocalTime) {
            return Time.valueOf((java.time.LocalTime) val);
        }
        if (val instanceof String) {
            return Time.valueOf((String) val);
        }
        return throwUnsupportedException(val, field);
    }
}
