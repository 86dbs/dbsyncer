/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.connector.gbase.validator;

import org.dbsyncer.common.util.StringUtil;
import org.dbsyncer.connector.gbase.constant.GBaseConfigConstant;
import org.dbsyncer.sdk.config.DatabaseConfig;
import org.dbsyncer.sdk.connector.database.AbstractDatabaseConnector;
import org.dbsyncer.sdk.connector.AbstractDataBaseConfigValidator;
import org.springframework.util.Assert;

import java.util.Map;

/**
 * GBase 8t 连接配置校验器
 *
 * @author 穿云
 * @version 1.0.0
 * @date 2026-12-25 18:00
 */
public final class GBaseConfigValidator extends AbstractDataBaseConfigValidator {

    @Override
    public void modify(AbstractDatabaseConnector connectorService, DatabaseConfig connectorConfig, Map<String, String> params) {
        super.modify(connectorService, connectorConfig, params);
        Assert.hasText(connectorConfig.getDatabase(), "GBase database is empty.");
        connectorConfig.setDatabase(connectorConfig.getDatabase().trim());
        String driverClassName = connectorConfig.getDriverClassName();
        if (StringUtil.isBlank(driverClassName)) {
            driverClassName = GBaseConfigConstant.INFORMIX_DRIVER;
        }
        Assert.isTrue(GBaseConfigConstant.INFORMIX_DRIVER.equals(driverClassName)
                        || GBaseConfigConstant.GBASEDBT_DRIVER.equals(driverClassName),
                "Unsupported GBase driverClassName: " + driverClassName);
        connectorConfig.setDriverClassName(driverClassName);

        String serverName = params.get(GBaseConfigConstant.SERVER_NAME);
        Assert.hasText(serverName, "GBase serverName is empty.");
        connectorConfig.getExtInfo().setProperty(GBaseConfigConstant.SERVER_NAME, serverName.trim());

        // 按选定驱动重建 URL，保证 driverClassName 与 URL 前缀匹配
        connectorConfig.setUrl(connectorService.buildJdbcUrl(connectorConfig, connectorConfig.getDatabase()));
    }
}
