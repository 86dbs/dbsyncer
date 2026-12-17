/**
 * DBSyncer Copyright 2020-2024 All Rights Reserved.
 */
package org.dbsyncer.connector.oracle.schema.support;

import oracle.sql.CLOB;
import org.dbsyncer.connector.oracle.OracleException;
import org.dbsyncer.connector.oracle.schema.OracleLobParameter;
import org.dbsyncer.sdk.model.Field;
import org.dbsyncer.sdk.schema.support.StringType;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.sql.Time;
import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * @Author 穿云
 * @Version 1.0.0
 * @Date 2024-12-25 00:03
 */
public final class OracleStringType extends StringType {

    private enum TypeEnum {

        CHAR("CHAR"), NCHAR("NCHAR"), VARCHAR2("VARCHAR2"), NVARCHAR2("NVARCHAR2"), CLOB("CLOB"), NCLOB("NCLOB"), LONG("LONG"), ROWID("ROWID"), UROWID("UROWID"), XMLTYPE("XMLTYPE"), SQLXML("SQLXML");

        private final String value;

        TypeEnum(String value) {
            this.value = value;
        }

        public String getValue() {
            return value;
        }

        public static boolean isLobStringType(String type) {
            return CLOB.value.equals(type)
                    || NCLOB.value.equals(type)
                    || LONG.value.equals(type);
        }
    }

    @Override
    public Set<String> getSupportedTypeName() {
        return Arrays.stream(TypeEnum.values()).map(TypeEnum::getValue).collect(Collectors.toSet());
    }

    @Override
    protected String merge(Object val, Field field) {
        if (val instanceof byte[]) {
            return new String((byte[]) val, StandardCharsets.UTF_8);
        }
        if (val instanceof CLOB) {
            return clobToString((CLOB) val);
        }
        return throwUnsupportedException(val, field);
    }

    public String clobToString(CLOB clob) {
        try (Reader is = clob.getCharacterStream(); BufferedReader br = new BufferedReader(is)) {
            String s = br.readLine();
            StringBuilder sb = new StringBuilder();
            while (s != null) {
                sb.append(s);
                s = br.readLine();
            }
            return sb.toString();
        } catch (SQLException | IOException e) {
            throw new OracleException(e);
        }
    }

    @Override
    protected Object convert(Object val, Field field) {
        if (val instanceof OracleLobParameter) {
            return val;
        }
        if (val instanceof Time) {
            return val.toString();
        }
        if (val instanceof String && TypeEnum.isLobStringType(field.getTypeName())) {
            return new OracleLobParameter((String) val, field);
        }
        return super.convert(val, field);
    }

}