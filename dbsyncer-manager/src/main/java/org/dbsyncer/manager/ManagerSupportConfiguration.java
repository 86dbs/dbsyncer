/**
 * DBSyncer Copyright 2020-2024 All Rights Reserved.
 */
package org.dbsyncer.manager;

import org.dbsyncer.manager.deployment.StandaloneService;
import org.dbsyncer.parser.impl.FullFlushServiceImpl;
import org.dbsyncer.sdk.enums.EditionEnum;
import org.dbsyncer.sdk.spi.CaptureAgentService;
import org.dbsyncer.sdk.spi.ClusterService;
import org.dbsyncer.sdk.spi.FullFlushService;
import org.dbsyncer.sdk.spi.LicenseService;
import org.dbsyncer.sdk.spi.ListenerExtensionService;
import org.dbsyncer.sdk.spi.ServiceFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.DependsOn;

import javax.annotation.Resource;

/**
 * @author AE86
 * @version 1.0.0
 * @date 2023-11-19 23:29
 */
@Configuration
public class ManagerSupportConfiguration {

    private static final Logger logger = LoggerFactory.getLogger(ManagerSupportConfiguration.class);

    @Resource
    private ServiceFactory serviceFactory;

    @Bean
    @ConditionalOnMissingBean(ClusterService.class)
    @DependsOn(value = "serviceFactory")
    public ClusterService clusterService() {
        ClusterService spi = serviceFactory.get(ClusterService.class);
        if (spi != null) {
            return spi;
        }
        return new StandaloneService();
    }

    @Bean
    @ConditionalOnMissingBean(CaptureAgentService.class)
    @DependsOn(value = "serviceFactory")
    public CaptureAgentService captureAgentService() {
        CaptureAgentService spi = serviceFactory.get(CaptureAgentService.class);
        if (spi != null) {
            return spi;
        }
        // 社区版空实现：全部走接口默认方法
        return new CaptureAgentService() {
        };
    }

    /** 增量监听器扩展由任务管理层装配，社区版保持连接器原有行为。 */
    @Bean
    @ConditionalOnMissingBean(ListenerExtensionService.class)
    @DependsOn(value = "serviceFactory")
    public ListenerExtensionService listenerExtensionService(LicenseService licenseService) {
        ListenerExtensionService spi = serviceFactory.get(ListenerExtensionService.class);
        if (spi != null) {
            return spi;
        }
        if (licenseService.getEditionEnum() == EditionEnum.PROFESSIONAL) {
            logger.error("专业版未加载 ListenerExtensionService，事务结束时不会清理表元数据，请检查平台模块及 SPI 注册文件。");
        }
        return listener -> { };
    }

    /**
     * 全量页级落库：优先 SPI，否则单机默认实现。
     */
    @Bean
    @ConditionalOnMissingBean(FullFlushService.class)
    @DependsOn(value = "serviceFactory")
    public FullFlushService fullFlushService() {
        FullFlushService spi = serviceFactory.get(FullFlushService.class);
        if (spi != null) {
            return spi;
        }
        return new FullFlushServiceImpl();
    }

}
