/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
import org.dbsyncer.connector.mysql.schema.support.MySQLStringType;
import org.dbsyncer.sdk.SdkException;
import org.dbsyncer.sdk.model.Field;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 验证源端数组/对象类型（如 ES dense_vector 向量字段，读取为 List）同步到 MySQL 字符类字段时的类型转换
 * <p>Gitee issue：ES dense_vector 同步报 "VarcharValueMapper can not find type [class java.util.ArrayList]"
 */
public class MySQLStringTypeTest {

    private final MySQLStringType type = new MySQLStringType();

    @Test
    public void testConvertVectorListToVarchar() {
        Field field = new Field("q_3072_vec", "VARCHAR", 0);
        List<Float> vector = new ArrayList<>(Arrays.asList(0.1f, 0.2f, 0.3f));
        Object val = type.convertValue(vector, field);
        Assert.assertTrue("List 应序列化为 JSON 字符串, 实际: " + val, val instanceof String);
        Assert.assertEquals("[0.1,0.2,0.3]", val);
    }

    @Test
    public void testConvertVectorListToText() {
        Field field = new Field("vec", "TEXT", 0);
        List<Float> vector = new ArrayList<>(Arrays.asList(1.5f, 2.5f));
        Object val = type.convertValue(vector, field);
        Assert.assertEquals("[1.5,2.5]", val);
    }

    @Test
    public void testConvertListToJsonColumn() {
        Field field = new Field("tags", "JSON", 0);
        List<String> tags = new ArrayList<>(Arrays.asList("a", "b"));
        Object val = type.convertValue(tags, field);
        Assert.assertEquals("[\"a\",\"b\"]", val);
    }

    @Test
    public void testConvertMapToVarchar() {
        Field field = new Field("extra", "VARCHAR", 0);
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("k", 1);
        Object val = type.convertValue(map, field);
        Assert.assertEquals("{\"k\":1}", val);
    }

    @Test
    public void testMergeVectorListToVarchar() {
        Field field = new Field("q_vec", "VARCHAR", 0);
        List<Float> vector = new ArrayList<>(Arrays.asList(0.25f, 0.75f));
        Object val = type.mergeValue(vector, field);
        Assert.assertEquals("[0.25,0.75]", val);
    }

    @Test
    public void testConvertStringStillWorks() {
        Field field = new Field("name", "VARCHAR", 0);
        Assert.assertEquals("hello", type.convertValue("hello", field));
    }

    @Test(expected = SdkException.class)
    public void testConvertUnsupportedTypeStillThrows() {
        Field field = new Field("name", "VARCHAR", 0);
        type.convertValue(new Object(), field);
    }
}
