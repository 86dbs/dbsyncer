/**
 * DBSyncer Copyright 2020-2023 All Rights Reserved.
 */
package org.dbsyncer.sdk.listener;

import org.dbsyncer.sdk.model.Table;

/** 监听器按需查询源表，不持有整库字段。 */
@FunctionalInterface
public interface TableMetadataProvider {

    Table getSourceTable(String name);
}
