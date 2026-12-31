/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.sdk.spi;

/**
 * 增量映射上下文的 SPI 标识。实现类还需实现 parser 模块的 TableGroupContext，
 * 由 parser 装配时校验，避免 SDK 反向依赖 parser 模型。
 *
 * @author wuji
 * @version 1.0.0
 * @date 2026-12-31 00:00
 */
public interface TableGroupContextService {
}
