/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.connector.gbase.schema.support;

import org.dbsyncer.sdk.model.Field;
import org.dbsyncer.sdk.schema.support.StringType;

import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * GBase 8t 字符类型
 *
 * @author 穿云
 * @version 1.0.0
 * @date 2026-12-25 18:00
 */
public final class GBaseStringType extends StringType {

    private enum TypeEnum {
        CHAR,
        CHARACTER,
        NCHAR,
        VARCHAR,
        CHARACTER_VARYING,
        CHAR_VARYING,
        NVARCHAR,
        NCHAR_VARYING,
        LVARCHAR,
        CLOB,
        TEXT,
        BSON,
        JSON,
        IDSSECURITYLABEL,
        UDT;

        private String value() {
            return name().replace('_', ' ');
        }
    }

    @Override
    public Set<String> getSupportedTypeName() {
        return Arrays.stream(TypeEnum.values()).map(TypeEnum::value).collect(Collectors.toSet());
    }

    @Override
    protected String merge(Object val, Field field) {
        if (val == null) {
            return null;
        }
        if (val instanceof String) {
            return (String) val;
        }
        return String.valueOf(val);
    }
}
