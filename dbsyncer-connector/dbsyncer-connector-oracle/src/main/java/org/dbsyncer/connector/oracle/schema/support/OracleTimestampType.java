/**
 * DBSyncer Copyright 2020-2024 All Rights Reserved.
 */
package org.dbsyncer.connector.oracle.schema.support;

import oracle.sql.TIMESTAMP;
import oracle.sql.TIMESTAMPLTZ;
import org.dbsyncer.sdk.SdkException;
import org.dbsyncer.common.util.DateFormatUtil;
import org.dbsyncer.sdk.model.Field;
import org.dbsyncer.sdk.schema.support.TimestampType;

import java.sql.Date;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * @Author 穿云
 * @Version 1.0.0
 * @Date 2024-12-25 00:03
 */
public final class OracleTimestampType extends TimestampType {

    private enum TypeEnum {

        TIMESTAMP("TIMESTAMP(6)"), TIMESTAMP_WITH_TIME_ZONE("TIMESTAMP(6) WITH TIME ZONE"), TIMESTAMP_WITH_LOCAL_TIME_ZONE("TIMESTAMP(6) WITH LOCAL TIME ZONE");

        private final String value;

        TypeEnum(String value) {
            this.value = value;
        }

        public String getValue() {
            return value;
        }
    }

    @Override
    public Set<String> getSupportedTypeName() {
        return Arrays.stream(TypeEnum.values()).map(TypeEnum::getValue).collect(Collectors.toSet());
    }

    @Override
    protected Timestamp merge(Object val, Field field) {
        if (val instanceof TIMESTAMPLTZ) {
            // 自定义查询可能直接返回 LTZ。此处没有会话连接，只能保留数据库时区下的日期时间。
            try {
                return TIMESTAMP.toTimestamp(((TIMESTAMPLTZ) val).getBytes());
            } catch (SQLException e) {
                throw new SdkException("Failed to decode TIMESTAMPLTZ for " + field.getName(), e);
            }
        }
        if (val instanceof String) {
            Timestamp timestamp = DateFormatUtil.stringToTimestamp((String) val);
            if (null != timestamp) {
                return timestamp;
            }
        }
        if (val instanceof Date) {
            Date date = (Date) val;
            return new Timestamp(date.getTime());
        }

        return throwUnsupportedException(val, field);
    }

}