package org.dbsyncer.connector.oracle.schema.support;

import oracle.sql.INTERVALDS;
import oracle.sql.INTERVALYM;
import org.dbsyncer.sdk.model.Field;
import org.dbsyncer.sdk.schema.support.StringType;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

public final class OracleIntervalType extends StringType {

    @Override
    public Set<String> getSupportedTypeName() {
        Set<String> names = new HashSet<>(Arrays.asList("INTERVALYM", "INTERVALDS"));
        // Oracle 元数据可能省略前导精度或小数秒精度。
        for (int i = -1; i <= 9; i++) {
            String precision = i < 0 ? "" : "(" + i + ")";
            names.add("INTERVAL YEAR" + precision + " TO MONTH");
            String day = "INTERVAL DAY" + precision + " TO SECOND";
            names.add(day);
            for (int j = 0; j <= 9; j++) {
                names.add(day + "(" + j + ")");
            }
        }
        return names;
    }

    @Override
    protected String merge(Object val, Field field) {
        if (val instanceof INTERVALYM) {
            return ((INTERVALYM) val).stringValue();
        }
        if (val instanceof INTERVALDS) {
            return ((INTERVALDS) val).stringValue();
        }
        return throwUnsupportedException(val, field);
    }

    @Override
    protected Object convert(Object val, Field field) {
        String type = field.getTypeName();
        String text = (String) super.convert(val, field);
        if (type.startsWith("INTERVAL YEAR") || "INTERVALYM".equals(type)) {
            return new INTERVALYM(text);
        }
        return new INTERVALDS(text);
    }
}
