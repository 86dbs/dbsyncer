/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.connector.gbase.schema.support;

import org.dbsyncer.sdk.model.Field;
import org.dbsyncer.sdk.schema.support.BooleanType;

import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * GBase 8t 布尔类型
 *
 * @author 穿云
 * @version 1.0.0
 * @date 2026-12-25 18:00
 */
public final class GBaseBooleanType extends BooleanType {

    @Override
    public Set<String> getSupportedTypeName() {
        return Arrays.stream(TypeEnum.values()).map(TypeEnum::name).collect(Collectors.toSet());
    }

    @Override
    protected Boolean merge(Object val, Field field) {
        if (val instanceof Number) {
            return ((Number) val).intValue() != 0;
        }
        if (val instanceof String) {
            String s = (String) val;
            return "t".equalsIgnoreCase(s) || "true".equalsIgnoreCase(s) || "1".equals(s);
        }
        return throwUnsupportedException(val, field);
    }

    private enum TypeEnum {
        BOOLEAN,
        BOOL
    }
}
