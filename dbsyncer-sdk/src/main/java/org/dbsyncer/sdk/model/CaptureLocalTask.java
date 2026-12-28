/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.sdk.model;

import org.dbsyncer.common.model.ConfigModel;
import org.dbsyncer.sdk.constant.ConfigConstant;

/**
 * 本地采集任务
 *
 * @author wuji
 * @version 1.0.0
 * @date 2026-11-13
 */
public class CaptureLocalTask extends ConfigModel {

    public CaptureLocalTask() {
        super.setType(ConfigConstant.CAPTURE_LOCAL);
    }

    /**
     * 连接器类型
     */
    private String connectorType;

    /**
     * Netty 监听端口
     */
    private Integer listenPort;

    /**
     * 会话认证密钥
     */
    private String agentSecret;

    /**
     * 采集/解析线程数
     */
    private Integer threadNum = 4;

    /**
     * 采集频率（毫秒）
     */
    private Integer captureIntervalMs = 1000;

    /**
     * 单帧最多推送事件数（避免一行超过协议长度）
     */
    private Integer pushBatch = 200;

    /**
     * 位点文件名（内容在文件中）
     */
    private String checkpoint = "tail.ckpt";

    private String publicKey;
    private String privateKey;

    /**
     * 源库 JDBC URL
     */
    private String jdbcUrl;

    private String username;
    private String password;

    private String asmJdbcUrl;
    private String asmUsername;
    private String asmPassword;

    public String getAsmJdbcUrl() {
        return asmJdbcUrl;
    }

    public void setAsmJdbcUrl(String asmJdbcUrl) {
        this.asmJdbcUrl = asmJdbcUrl;
    }

    public String getAsmUsername() {
        return asmUsername;
    }

    public void setAsmUsername(String asmUsername) {
        this.asmUsername = asmUsername;
    }

    public String getAsmPassword() {
        return asmPassword;
    }

    public void setAsmPassword(String asmPassword) {
        this.asmPassword = asmPassword;
    }

    public String getConnectorType() {
        return connectorType;
    }

    public void setConnectorType(String connectorType) {
        this.connectorType = connectorType;
    }

    public Integer getListenPort() {
        return listenPort;
    }

    public void setListenPort(Integer listenPort) {
        this.listenPort = listenPort;
    }

    public String getAgentSecret() {
        return agentSecret;
    }

    public void setAgentSecret(String agentSecret) {
        this.agentSecret = agentSecret;
    }

    public Integer getThreadNum() {
        return threadNum;
    }

    public void setThreadNum(Integer threadNum) {
        this.threadNum = threadNum;
    }

    public Integer getCaptureIntervalMs() {
        return captureIntervalMs;
    }

    public void setCaptureIntervalMs(Integer captureIntervalMs) {
        this.captureIntervalMs = captureIntervalMs;
    }

    public Integer getPushBatch() {
        return pushBatch;
    }

    public void setPushBatch(Integer pushBatch) {
        this.pushBatch = pushBatch;
    }

    public String getCheckpoint() {
        return checkpoint;
    }

    public void setCheckpoint(String checkpoint) {
        this.checkpoint = checkpoint;
    }

    public String getPublicKey() {
        return publicKey;
    }

    public void setPublicKey(String publicKey) {
        this.publicKey = publicKey;
    }

    public String getPrivateKey() {
        return privateKey;
    }

    public void setPrivateKey(String privateKey) {
        this.privateKey = privateKey;
    }

    public String getJdbcUrl() {
        return jdbcUrl;
    }

    public void setJdbcUrl(String jdbcUrl) {
        this.jdbcUrl = jdbcUrl;
    }

    public String getUsername() {
        return username;
    }

    public void setUsername(String username) {
        this.username = username;
    }

    public String getPassword() {
        return password;
    }

    public void setPassword(String password) {
        this.password = password;
    }

}
