/**
 * DBSyncer Copyright 2020-2024 All Rights Reserved.
 */
package org.dbsyncer.parser;

import org.dbsyncer.parser.flush.impl.DefaultBufferActuatorRouter;
import org.dbsyncer.parser.flush.impl.TableGroupBufferActuator;
import org.dbsyncer.parser.impl.TableGroupContextImpl;
import org.dbsyncer.sdk.spi.BufferActuatorRouterService;
import org.dbsyncer.sdk.spi.ServiceFactory;
import org.dbsyncer.sdk.spi.TableGroupBufferActuatorService;
import org.dbsyncer.sdk.spi.TableGroupContextService;
import org.dbsyncer.sdk.spi.ValidateSyncDetailService;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.DependsOn;

import javax.annotation.Resource;

/**
 * @author AE86
 * @version 1.0.0
 * @date 2024-01-25 23:43
 */
@Configuration
public class ParserSupportConfiguration {

    @Resource
    private ServiceFactory serviceFactory;

    @Bean
    @ConditionalOnMissingBean(TableGroupContext.class)
    @DependsOn("serviceFactory")
    public TableGroupContext tableGroupContext() {
        TableGroupContextService service = serviceFactory.get(TableGroupContextService.class);
        if (service != null) {
            return TableGroupContext.class.cast(service);
        }
        return new TableGroupContextImpl();
    }

    @Bean
    @ConditionalOnMissingBean
    @DependsOn(value = "serviceFactory")
    public TableGroupBufferActuatorService tableGroupBufferActuatorService() {
        TableGroupBufferActuatorService service = serviceFactory.get(TableGroupBufferActuatorService.class);
        if (service != null) {
            return service;
        }
        return new TableGroupBufferActuator();
    }

    @Bean
    @ConditionalOnMissingBean
    @DependsOn(value = "serviceFactory")
    public BufferActuatorRouterService bufferActuatorRouterService() {
        BufferActuatorRouterService service = serviceFactory.get(BufferActuatorRouterService.class);
        if (service != null) {
            return service;
        }
        return new DefaultBufferActuatorRouter();
    }

    @Bean
    @ConditionalOnMissingBean
    @DependsOn(value = {"serviceFactory"})
    public ValidateSyncDetailService validateSyncerDetailService() {
        ValidateSyncDetailService service = serviceFactory.get(ValidateSyncDetailService.class);
        if (service != null) {
            return service;
        }
        return new ValidateSyncDetailService() {
        };
    }
}
