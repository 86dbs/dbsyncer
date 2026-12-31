/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.biz.task;

import org.dbsyncer.biz.MappingTableCatalog;
import org.dbsyncer.biz.TableGroupService;
import org.dbsyncer.common.dispatch.AbstractDispatchTask;
import org.dbsyncer.common.dispatch.DispatchTaskService;
import org.dbsyncer.common.enums.DispatchTaskEnum;
import org.dbsyncer.common.util.StringUtil;
import org.dbsyncer.parser.MappingProfile;
import org.dbsyncer.parser.model.Mapping;
import org.dbsyncer.parser.util.ConnectorServiceContextUtil;
import org.dbsyncer.sdk.SdkException;
import org.dbsyncer.sdk.enums.TableTypeEnum;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.io.BufferedReader;
import java.io.StringReader;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.StringJoiner;
import java.util.stream.Stream;

/**
 * 异步写入表映射（匹配相似表或自定义 tableGroups），完成后提交 MappingCountTask。
 *
 * @author AE86
 * @version 1.0.0
 * @date 2026/4/8
 */
@Service
public final class MappingMatchTableTask extends AbstractDispatchTask {

    private final Logger logger = LoggerFactory.getLogger(getClass());

    private String mappingId;

    /**
     * 非空时按自定义文本映射；为空时按源/目标同名表自动匹配。
     */
    private String tableGroups;

    @Resource
    private TableGroupService tableGroupService;

    @Resource
    private MappingProfile mappingProfile;

    @Resource
    private MappingTableCatalog tableCatalog;

    @Resource
    private DispatchTaskService dispatchTaskService;

    @Resource
    private MappingCountTask mappingCountTask;

    @Override
    public DispatchTaskEnum getType() {
        return DispatchTaskEnum.MAPPING_MATCH_TABLE;
    }

    @Override
    public String getUniqueId() {
        return mappingId;
    }

    @Override
    public void execute() {
        Mapping mapping = mappingProfile.get(mappingId);
        if (mapping == null) {
            logger.warn("Mapping not found, skip match table, mappingId={}", mappingId);
            return;
        }
        int added;
        if (StringUtil.isNotBlank(tableGroups)) {
            added = matchCustomizedTableGroups(mappingId, tableGroups);
            logger.info("自定义表映射完成:{}, 新增{}张表映射", mapping.getName(), added);
        } else {
            added = matchSimilarTableGroups(mapping, tableCatalog, tableGroupService);
            logger.info("自动匹配完成:{}, 新增{}张表映射", mapping.getName(), added);
        }

        MappingCountTask task = (MappingCountTask) mappingCountTask.clone();
        task.setMappingId(mapping.getId());
        dispatchTaskService.execute(task);
    }

    /** 按名称分批匹配，每批释放目录连接后再查询字段。 */
    static int matchSimilarTableGroups(Mapping mapping, MappingTableCatalog tableCatalog,
                                       TableGroupService tableGroupService) {
        return tableCatalog.match(ConnectorServiceContextUtil.buildConnectorServiceContext(mapping, true),
                ConnectorServiceContextUtil.buildConnectorServiceContext(mapping, false),
                (sources, targets) -> tableGroupService.addMatchedTables(mapping.getId(), sources, targets),
                () -> tableGroupService.finishMatchedTables(mapping.getId()));
    }

    /**
     * 按自定义文本批量落库（每行可含独立 fieldMappings）。
     */
    private int matchCustomizedTableGroups(String id, String tableGroupsText) {
        try (Stream<String> lines = new BufferedReader(new StringReader(tableGroupsText)).lines()) {
            return tableGroupService.addWithoutCountBatch(id, lines.map(line -> parseLine(id, line))
                    .filter(Objects::nonNull).iterator());
        }
    }

    private Map<String, String> parseLine(String id, String line) {
        if (StringUtil.isBlank(line)) {
            return null;
        }
        String[] parts = StringUtil.split(line, StringUtil.EQUAL);
        if (parts.length == 0) {
            return null;
        }
        String[] names = StringUtil.split(parts[0], StringUtil.VERTICAL_LINE);
        if (names.length != 2) {
            return null;
        }
        try {
            return buildTableGroupParams(id, names[0], names[1], parts.length == 2 ? parts[1] : StringUtil.EMPTY);
        } catch (SdkException e) {
            logger.error(e.getMessage(), e);
            return null;
        }
    }

    private Map<String, String> buildTableGroupParams(String id, String sourceTableName, String targetTableName, String fieldMappings) {
        Map<String, String> params = new HashMap<>();
        params.put("mappingId", id);
        params.put("sourceTable", sourceTableName);
        params.put("targetTable", targetTableName);
        params.put("sourceType", TableTypeEnum.TABLE.getCode());
        params.put("targetType", TableTypeEnum.TABLE.getCode());
        // A1*|A2*,B1|B2,|C3
        if (StringUtil.isNotBlank(fieldMappings)) {
            String[] mappings = StringUtil.split(fieldMappings, StringUtil.COMMA);
            StringJoiner fms = new StringJoiner(StringUtil.COMMA);
            StringJoiner sPk = new StringJoiner(StringUtil.COMMA);
            StringJoiner tPk = new StringJoiner(StringUtil.COMMA);
            for (String mapping : mappings) {
                String[] m = StringUtil.split(mapping, "\\" + StringUtil.VERTICAL_LINE);
                if (m.length == 2) {
                    fms.add(replaceStar(m[0], sPk) + StringUtil.VERTICAL_LINE + replaceStar(m[1], tPk));
                    continue;
                }
                // |C2,C3|
                if (m.length == 1) {
                    String name = replaceStar(m[0], tPk);
                    if (StringUtil.startsWith(mapping, StringUtil.VERTICAL_LINE)) {
                        fms.add(StringUtil.VERTICAL_LINE + name);
                        continue;
                    }
                    fms.add(name + StringUtil.VERTICAL_LINE);
                }
            }
            params.put("fieldMappings", fms.toString());
            if (StringUtil.isNotBlank(sPk.toString())) {
                params.put("sourceTablePK", sPk.toString());
            }
            if (StringUtil.isNotBlank(tPk.toString())) {
                params.put("targetTablePK", tPk.toString());
            }
        }
        return params;
    }

    private String replaceStar(String name, StringJoiner joiner) {
        if (StringUtil.endsWith(name, StringUtil.STAR)) {
            name = StringUtil.replace(name.trim(), StringUtil.STAR, StringUtil.EMPTY);
            joiner.add(name);
        }
        return name;
    }

    public void setMappingId(String mappingId) {
        this.mappingId = mappingId;
    }

    public void setTableGroups(String tableGroups) {
        this.tableGroups = tableGroups;
    }

}
