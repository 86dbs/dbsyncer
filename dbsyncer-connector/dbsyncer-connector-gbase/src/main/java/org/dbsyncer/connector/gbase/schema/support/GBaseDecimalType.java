/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.connector.gbase.schema.support;

import org.dbsyncer.sdk.model.Field;
import org.dbsyncer.sdk.schema.support.DecimalType;
import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;
import java.math.BigDecimal;

/**
 * GBase 8t DECIMAL / MONEY 类型
 *
 * @author 穿云
 * @version 1.0.0
 * @date 2026-12-25 18:00
 */
public final class GBaseDecimalType extends DecimalType {

    @Override
    public Set<String> getSupportedTypeName() {
        return Arrays.stream(TypeEnum.values()).map(TypeEnum::name).collect(Collectors.toSet());
    }

    @Override
    protected BigDecimal merge(Object val, Field field) {
        if (val instanceof java.math.BigDecimal) {
            return (BigDecimal) val;
        }
        if (val instanceof Number) {
            return BigDecimal.valueOf(((Number) val).doubleValue());
        }
        if (val instanceof String) {
            return new BigDecimal(((String) val).trim());
        }
        return throwUnsupportedException(val, field);
    }

    private enum TypeEnum {
        DECIMAL,
        DEC,
        NUMERIC,
        MONEY,
        SMALLMONEY
    }
}
