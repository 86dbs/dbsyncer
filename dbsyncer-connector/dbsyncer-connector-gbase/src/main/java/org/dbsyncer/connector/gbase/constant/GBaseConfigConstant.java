/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.connector.gbase.constant;

/**
 * GBase 8t 连接配置常量
 *
 * @author 穿云
 * @version 1.0.0
 * @date 2026-12-25 18:00
 */
public final class GBaseConfigConstant {

    /**
     * 数据库服务器实例名（INFORMIXSERVER / GBASEDBTSERVER）
     */
    public static final String SERVER_NAME = "serverName";

    /**
     * 默认驱动：IBM Informix JDBC（GBase 8t 12.10 常用）
     */
    public static final String INFORMIX_DRIVER = "com.informix.jdbc.IfxDriver";

    /**
     * 南大通用 GBase 8s/8t 官方 JDBC 驱动
     */
    public static final String GBASEDBT_DRIVER = "com.gbasedbt.jdbc.Driver";

    /**
     * IBM Informix JDBC URL 前缀
     */
    public static final String INFORMIX_URL_PREFIX = "jdbc:informix-sqli://";

    /**
     * 南大通用 GBase JDBC URL 前缀
     */
    public static final String GBASEDBT_URL_PREFIX = "jdbc:gbasedbt-sqli://";

    /**
     * Informix 系数据库默认系统库，整库同步时排除
     */
    public static final String[] SYSTEM_DATABASES = {
            "sysmaster", "sysutils", "sysadmin", "sysuser", "sysmgid"
    };

    private GBaseConfigConstant() {
    }
}
