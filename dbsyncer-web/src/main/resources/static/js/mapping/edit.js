// 修改驱动名称
function mappingModifyName() {
    const $name = $("#mapping_name_modify");
    const tmp = $name.text();
    $name.text("");
    $name.append("<input type='text' class='form-control text-md'/>");
    const $input = $name.find("input");
    $input.focus().val(tmp);
    $input.blur(function () {
        $name.text($(this).val());
        $("#mappingModifyForm input[name='name']").val($(this).val());
        $input.unbind();
    });
}

// 绑定全量+增量切换事件
function bindMappingModelChange() {
    const mappingModel = $('#mapping_model').radioGroup({
        theme: 'info',
        size: 'md',
        onChange: function(value, label) {
            showSuperConfig(value);
        }
    });
    // 渲染选择radio配置
    showSuperConfig(mappingModel.getValue());
}
function showSuperConfig(model){
    const full = $("#mapping_full");
    const increment = $("#mapping_increment");
    if ('full' === model) {
        increment.addClass("hidden");
    } else {
        increment.removeClass("hidden");
    }
}

// 绑定日志+定时切换事件
function bindIncrementConfigChange(){
    const incrementStrategy = $('#increment_strategy').radioGroup({
        theme: 'info',
        size: 'md',
        onChange: function(value, label) {
            showIncrementConfig(value);
        }
    });
    // 渲染选择radio配置
    showIncrementConfig(incrementStrategy.getValue());
}
function showIncrementConfig(model){
    const incrementQuartz = $("#increment_quartz");
    if ('timing' === model) {
        incrementQuartz.removeClass("hidden");
    } else {
        incrementQuartz.addClass("hidden");
    }
    const incrementAgent = $("#increment_agent");
    if ('agent' === model) {
        incrementAgent.removeClass("hidden");
        loadCaptureRemoteOptions();
    } else {
        incrementAgent.addClass("hidden");
    }
}

function loadCaptureRemoteOptions() {
    const $select = $("#captureTaskId");
    if ($select.data("loaded")) {
        return;
    }
    doPoster("/capture/query", {type: "captureRemote"}, function (response) {
        if (!response.success) {
            bootGrowl(response.message, "danger");
            return;
        }
        const selected = $select.attr("data-selected");
        const rows = response.data && response.data.data ? response.data.data : [];
        rows.forEach(function (row) {
            if (row.type !== "captureRemote") {
                return;
            }
            const $option = $("<option></option>").val(row.id).text(row.name || row.id);
            if (row.id === selected) {
                $option.prop("selected", true);
            }
            $select.append($option);
        });
        $select.data("loaded", true);
        if ($select.data("dbSelectInitialized")) {
            const api = $select.data("dbSelect");
            if (api && typeof api.destroy === "function") {
                api.destroy();
            }
        }
        initSelect($select);
    });
}

// 修改增量点配置
function bindSnapshotModifyClick() {
    $(".metaSnapshotModify").click(function(){
        const $cell = $(this).closest('tr').find("td:eq(2)");
        const oldValue = $cell.text();
        const $input = $('<input type="text" class="form-control"/>').val(oldValue);

        $cell.html($input);
        $input.focus().select();

        $input.one('blur', function () {
            const newValue = $(this).val();
            $cell.text(newValue);
            if (oldValue !== newValue) {
                createMetaSnapshotParams();
            }
        });
    })
}
// 生成增量点配置参数
function createMetaSnapshotParams() {
    const snapshot = {};
    $("#mappingMetaSnapshotConfig tr").each(function () {
        snapshot[$(this).find("td:eq(1)").text()] = $(this).find("td:eq(2)").text();
    });
    $("#metaSnapshot").val(JSON.stringify(snapshot));
}


function resolveConnectorType($connector, connectorId) {
    const fromSelect = typeof resolveConnectorTypeFromSelect === 'function'
        ? resolveConnectorTypeFromSelect($connector, connectorId) : '';
    if (fromSelect) {
        return fromSelect;
    }
    if (!$connector || !connectorId) {
        return '';
    }
    const $option = $connector.find('option[value="' + connectorId + '"]');
    if (!$option.length) {
        return '';
    }
    const text = $option.text() || '';
    const match = text.match(/\(([^()]+)\)\s*$/);
    return match && match[1] ? match[1].trim() : '';
}

function isOracleConnector($connector, connectorId) {
    const type = resolveConnectorType($connector, connectorId);
    // 达梦 / OceanBaseOracle / GBase 8t 与 Oracle 一样以 Schema(用户/库) 为命名空间，无独立库列表
    return type && ['oracle', 'dameng', 'oceanbaseoracle', 'gbase'].indexOf(String(type).toLowerCase()) >= 0;
}

function toggleDatabaseFieldVisibility($database, hide) {
    $database.closest('.form-item').toggleClass('hidden', !!hide);
}

function onDBChange(connectorId, schemaSelect, dbName, defaultSchema, oracleMode) {
    schemaSelect.setData([]);
    schemaSelect.setValues([], true);
    if (!connectorId) {
        return;
    }
    if (!oracleMode && !dbName) {
        return;
    }
    doGetter('/connector/getSchema', {id: connectorId, database: dbName || ''}, function (response) {
        if (response.success) {
            const schemas = response.data || [];
            const array = schemas.map(function (schema) {
                return {label: schema, value: schema, disabled: false};
            });
            schemaSelect.setData(array);
            if (defaultSchema && array.some(function (item) { return item.value === defaultSchema; })) {
                schemaSelect.setValues([defaultSchema], true);
            }
        } else {
            bootGrowl("获取Schema信息失败: " + response.message, "danger");
        }
    });
}

function onConnectorChange(connectorId, dbSelect, schemaSelect, $connector, $database, defaultDatabase, defaultSchema) {
    const oracleMode = isOracleConnector($connector, connectorId);
    toggleDatabaseFieldVisibility($database, oracleMode);

    dbSelect.setData([]);
    dbSelect.setValues([], true);
    schemaSelect.setData([]);
    schemaSelect.setValues([], true);
    if (!connectorId) {
        return;
    }
    if (oracleMode) {
        onDBChange(connectorId, schemaSelect, '', defaultSchema, true);
        return;
    }
    doGetter('/connector/getDatabase', {id: connectorId}, function (response) {
        if (response.success) {
            const databases = response.data || [];
            const db = databases.map(function (dbName) {
                return {label: dbName, value: dbName, disabled: false};
            });
            dbSelect.setData(db);
            if (defaultDatabase && db.some(function (item) { return item.value === defaultDatabase; })) {
                dbSelect.setValues([defaultDatabase], true);
                onDBChange(connectorId, schemaSelect, defaultDatabase, defaultSchema, false);
            }
        } else {
            bootGrowl("获取数据库信息失败: " + response.message, "danger");
        }
    });
}

function initDBSelect($connector, $database, $schema, role) {
    // 为每个 select 组维护独立的连接器ID，避免上下文串用
    let currentConnectorId = null;
    const defaultDatabase = $database.data("database") || '';
    const defaultSchema = $schema.data("schema") || '';

    const schemaSelect = $schema.dbSelect({
        type: 'single',
        defaultValue: defaultSchema ? [defaultSchema] : null
    });
    const dbSelect = $database.dbSelect({
        type: 'single',
        defaultValue: defaultDatabase ? [defaultDatabase] : null,
        onSelect: function (selected) {
            if (currentConnectorId) {
                onDBChange(currentConnectorId, schemaSelect, selected.length >= 1 ? selected[0] : '', '', false);
            }
        }
    });
    const connectorSelect = $connector.dbSelect(buildRemoteConnectorSelectOptions({
        role: role,
        defaultValue: $connector.data('defaultId') || '',
        defaultLabel: $connector.data('defaultLabel') || '',
        defaultType: $connector.data('defaultType') || '',
        preferredType: $connector.data('defaultType') || '',
        onSelect: function (connectorId) {
            currentConnectorId = connectorId.length >= 1 ? connectorId[0] : '';
            onConnectorChange(currentConnectorId, dbSelect, schemaSelect, $connector, $database);
        }
    }));

    // 初始化：如果有默认选中的连接器，加载库列表
    const selected = connectorSelect.getValues();
    if (selected.length >= 1) {
        currentConnectorId = selected[0];
        onConnectorChange(currentConnectorId, dbSelect, schemaSelect, $connector, $database, defaultDatabase, defaultSchema);
    }
}

$(function () {
    // 定义返回函数，子页面返回
    window.backIndexPage = function () {
        doLoader('/mapping/list');
    };

    initDBSelect($('#sourceConnectorId'), $('#sourceDatabase'), $('#sourceSchema'), 'source');
    initDBSelect($('#targetConnectorId'), $('#targetDatabase'), $('#targetSchema'), 'target');
    // 绑定全量+增量切换事件
    bindMappingModelChange();
    // 绑定日志+定时切换事件
    bindIncrementConfigChange();
    // 绑定增量点配置编辑事件
    bindSnapshotModifyClick();

    // 保存
    $("#mappingSubmitBtn").click(function () {
        let $form = $("#mappingModifyForm");
        if (validateForm($form)) {
            const $btn = $(this);
            const originalText = $btn.html();
            $btn.html('<i class="fa fa-spinner fa-spin"></i> 保存中...').prop('disabled', true);
            doPoster("/mapping/edit", $form.serializeJson(), function (response) {
                $btn.html(originalText).prop('disabled', false);
                if (response.success === true) {
                    bootGrowl("保存成功!", "success");
                    const rawStr = localStorage.getItem("dbsyncer.pagination.mapping-list");
                    const raw = JSON.parse(rawStr);
                    raw.pageNum = 1;
                    localStorage.setItem('dbsyncer.pagination.mapping-list', JSON.stringify(raw));
                    // 返回到默认主页
                    backIndexPage();
                } else {
                    bootGrowl(response.message, "danger");
                }
            });
        }
    });

})