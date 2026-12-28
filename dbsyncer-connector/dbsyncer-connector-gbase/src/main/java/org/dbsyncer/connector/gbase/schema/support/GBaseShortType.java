/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.connector.gbase.schema.support;

import org.dbsyncer.sdk.model.Field;
import org.dbsyncer.sdk.schema.support.ShortType;

import java.util.Collections;
import java.util.Set;

/**
 * GBase 8t SMALLINT 类型
 *
 * @author 穿云
 * @version 1.0.0
 * @date 2026-12-25 18:00
 */
public final class GBaseShortType extends ShortType {

    @Override
    public Set<String> getSupportedTypeName() {
        return Collections.singleton("SMALLINT");
    }

    @Override
    protected Short merge(Object val, Field field) {
        if (val instanceof Number) {
            return ((Number) val).shortValue();
        }
        if (val instanceof Boolean) {
            return (short) ((Boolean) val ? 1 : 0);
        }
        if (val instanceof String) {
            return Short.valueOf(((String) val).trim());
        }
        return throwUnsupportedException(val, field);
    }
}
