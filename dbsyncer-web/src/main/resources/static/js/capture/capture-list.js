/**
 * 采集任务列表（本地 / 远端独立页面与权限）
 */
(function (window) {
    'use strict';

    function escapeHtml(text) {
        if (text === null || text === undefined) {
            return '';
        }
        return String(text)
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;')
            .replace(/'/g, '&#39;');
    }

    function formatTime(ms) {
        if (!ms) {
            return '-';
        }
        var d = new Date(Number(ms));
        if (isNaN(d.getTime())) {
            return '-';
        }
        var pad = function (n) {
            return n < 10 ? '0' + n : '' + n;
        };
        return d.getFullYear() + '-' + pad(d.getMonth() + 1) + '-' + pad(d.getDate())
            + ' ' + pad(d.getHours()) + ':' + pad(d.getMinutes()) + ':' + pad(d.getSeconds());
    }

    function resolvePageMeta() {
        var $root = $('.form-container[data-capture-type]').first();
        var type = $root.attr('data-capture-type') || 'captureLocal';
        var editPermission = $root.attr('data-edit-permission')
            || (type === 'captureRemote' ? 'captureRemote:edit' : 'captureLocal:edit');
        var pageBase = $root.attr('data-page-base')
            || (type === 'captureRemote' ? '/capture/remote' : '/capture/local');
        return {
            type: type,
            editPermission: editPermission,
            pageBase: pageBase,
            listUrl: pageBase + '/list'
        };
    }

    /**
     * 与 CommonTaskStatusEnum / 其它任务列表对齐：未运行、运行中、停止中。
     */
    function getTaskStateConfig(taskId) {
        return {
            0: {
                icon: 'fa-play',
                title: '启动',
                onclick: "startCaptureTask('" + taskId + "')",
                disabled: false,
                class: 'badge-info',
                text: '未运行'
            },
            1: {
                icon: 'fa-pause',
                title: '停止',
                onclick: "stopCaptureTask('" + taskId + "')",
                disabled: false,
                class: 'badge-success',
                text: '运行中'
            },
            2: {
                icon: 'fa-spinner fa-spin',
                title: '停止中',
                text: '停止中',
                disabled: true,
                class: 'badge-warning'
            }
        };
    }

    /**
     * 启动中的任务：点击启动后、后端返回前，状态展示“启动中”，按钮变为加载中。
     */
    var startingTaskIds = {};

    /**
     * 启动中按钮的原始属性，失败时还原。
     */
    var startingButtonBackup = {};

    function isStarting(taskId) {
        return !!taskId && startingTaskIds[taskId] === true;
    }

    /**
     * 定位指定任务的状态操作按钮（按 data-task-id 匹配，避免拼接选择器）。
     */
    function findStateButton(taskId) {
        var found = null;
        $('#captureTaskTableBody .js-state-btn').each(function () {
            if ($(this).attr('data-task-id') === taskId) {
                found = $(this);
                return false;
            }
        });
        return found;
    }

    /**
     * 标记任务为“启动中”，并原地更新该行状态徽章与操作按钮。
     */
    function markTaskStarting(taskId) {
        startingTaskIds[taskId] = true;
        var $btn = findStateButton(taskId);
        if (!$btn) {
            return;
        }
        startingButtonBackup[taskId] = {
            html: $btn.html(),
            onclick: $btn.attr('onclick'),
            title: $btn.attr('title'),
            badgeText: $btn.closest('tr').find('.js-state-badge').text(),
            badgeClass: $btn.closest('tr').find('.js-state-badge').attr('class')
        };
        $btn.addClass('is-loading').attr('disabled', 'disabled').removeAttr('onclick')
            .html('<i class="fa fa-spinner fa-spin"></i>')
            .attr('title', '启动中');
        var $row = $btn.closest('tr');
        $row.find('.js-state-badge')
            .removeClass('badge-info badge-success badge-warning badge-primary badge-error')
            .addClass('badge-info')
            .text('启动中');
        // 启动中：删除按钮仍展示，仅置灰不可点
        $row.find('.table-action-btn.delete').addClass('is-loading').prop('disabled', true);
    }

    /**
     * 取消“启动中”标记；restore=true 时还原按钮与状态徽章（失败路径使用）。
     */
    function clearTaskStarting(taskId, restore) {
        delete startingTaskIds[taskId];
        var backup = startingButtonBackup[taskId];
        delete startingButtonBackup[taskId];
        var $btn = findStateButton(taskId);
        if (!$btn) {
            return;
        }
        if (!restore) {
            // 成功路径：列表会重新渲染，这里仅解锁按钮，避免误触
            $btn.removeClass('is-loading').removeAttr('disabled');
            $btn.closest('tr').find('.table-action-btn.delete')
                .removeClass('is-loading').prop('disabled', false);
            return;
        }
        if (backup) {
            $btn.html(backup.html);
            if (backup.onclick) {
                $btn.attr('onclick', backup.onclick);
            }
            if (backup.title) {
                $btn.attr('title', backup.title);
            }
            var $badge = $btn.closest('tr').find('.js-state-badge');
            if (backup.badgeText) {
                $badge.text(backup.badgeText);
            }
            if (backup.badgeClass) {
                $badge.attr('class', backup.badgeClass);
            }
        }
        $btn.removeClass('is-loading').removeAttr('disabled');
        $btn.closest('tr').find('.table-action-btn.delete')
            .removeClass('is-loading').prop('disabled', false);
    }

    function renderTaskStateText(state, taskId) {
        if (isStarting(taskId)) {
            return '<span class="badge badge-info js-state-badge">启动中</span>';
        }
        var stateConfig = getTaskStateConfig('');
        var config = stateConfig[Number(state)] || stateConfig[0];
        return '<span class="badge ' + config.class + ' js-state-badge">' + config.text + '</span>';
    }

    function renderTaskStateButton(state, taskId) {
        if (isStarting(taskId)) {
            return '<button class="table-action-btn play js-state-btn is-loading" data-task-id="' + escapeHtml(taskId) + '" title="启动中" disabled>'
                + '<i class="fa fa-spinner fa-spin"></i></button>';
        }
        var stateConfig = getTaskStateConfig(taskId);
        var config = stateConfig[Number(state)] || stateConfig[0];
        var disabledAttr = config.disabled ? ' disabled' : '';
        var onclickAttr = config.onclick ? ' onclick="' + config.onclick + '"' : '';
        return '<button class="table-action-btn play js-state-btn" data-task-id="' + escapeHtml(taskId) + '" title="' + config.title + '"'
            + onclickAttr + disabledAttr + '>'
            + '<i class="fa ' + config.icon + '"></i></button>';
    }

    var pageMeta = resolvePageMeta();
    var captureType = pageMeta.type;
    var pagination = null;

    /**
     * 远端采集配置：无独立启停，仅编辑/删除（运行中不可删）。
     */
    function renderActions(task) {
        var canEdit = !window.DBSPermission || DBSPermission.has(pageMeta.editPermission);
        var state = Number(task.state) || 0;
        var running = state === 1 || state === 2;
        var editBtn = canEdit ? `
            <button class="table-action-btn view" title="修改" onclick="doLoader('${pageMeta.pageBase}/page/edit?id=${escapeHtml(task.id)}')">
                <i class="fa fa-edit"></i>
            </button>` : '';
        var deleteBtn = canEdit && !running ? `
            <button class="table-action-btn delete" title="删除" onclick="deleteCaptureTask('${escapeHtml(task.id)}')">
                <i class="fa fa-trash"></i>
            </button>` : '';
        return `
            <div class="flex items-center">
                ${editBtn}
                ${deleteBtn}
            </div>`;
    }

    function displayText(value) {
        if (value === null || value === undefined || value === '') {
            return '-';
        }
        return escapeHtml(value);
    }

    function renderLocalActions(task) {
        var canEdit = !window.DBSPermission || DBSPermission.has(pageMeta.editPermission);
        var state = Number(task.state) || 0;
        // 启动中不属于“运行中”，删除按钮仍展示（仅置灰不可点）
        var running = state === 1 || state === 2;
        var starting = isStarting(task.id);
        var clientsBtn = `
            <button class="table-action-btn view js-view-local-clients" title="查看客户端"
                    data-task-id="${escapeHtml(task.id)}" data-task-name="${escapeHtml(task.name || '')}">
                <i class="fa fa-desktop"></i>
            </button>`;
        var editBtn = canEdit ? `
            <button class="table-action-btn view" title="修改" onclick="doLoader('${pageMeta.pageBase}/page/edit?id=${escapeHtml(task.id)}')">
                <i class="fa fa-edit"></i>
            </button>` : '';
        var stateBtn = canEdit ? renderTaskStateButton(state, task.id) : '';
        var deleteBtn = canEdit && !running ? `
            <button class="table-action-btn delete${starting ? ' is-loading' : ''}" title="删除"${starting ? ' disabled' : ''} onclick="deleteCaptureTask('${escapeHtml(task.id)}')">
                <i class="fa fa-trash"></i>
            </button>` : '';
        return `
            <div class="flex items-center">
                ${clientsBtn}
                ${editBtn}
                ${stateBtn}
                ${deleteBtn}
            </div>`;
    }

    function renderLocalRow(task) {
        var serviceStatus = task.serviceAvailable === true
            ? '<span class="text-success">正常</span>'
            : task.serviceAvailable === false ? '<span class="text-error">未授权</span>' : '-';
        var portText = task.listenPort ? String(task.listenPort) : '-';
        var taskHtml = '<div class="flex flex-col white-space-none">'
            + '<div>' + displayText(task.name) + '</div>'
            + '<div class="mt-1 text-xs"><span class="text-tertiary">端口</span> ' + escapeHtml(portText) + '</div>'
            + '</div>';
        var statusHtml = '<div class="flex flex-col white-space-none">'
            + '<div>' + renderTaskStateText(task.state, task.id) + '</div>'
            + '<div class="mt-1 text-xs"><span class="text-tertiary">授权：</span> ' + serviceStatus + '</div>'
            + '<div class="mt-1 text-xs"><span class="text-tertiary">类型：</span> ' + displayText(task.connectorType) + '</div>'
            + '</div>';
        var runtimeHtml = stackCell([
            {label: '队列', value: displayText(task.queueCapacityText)},
            {label: '更新', value: escapeHtml(formatTime(task.updateTime))}
        ]);
        return '<tr>'
            + '<td>' + taskHtml + '</td>'
            + '<td>' + statusHtml + '</td>'
            + '<td>' + runtimeHtml + '</td>'
            + '<td>' + renderCheckpointCell(task) + '</td>'
            + '<td>' + renderLocalActions(task) + '</td>'
            + '</tr>';
    }

    function renderClientRows(clients) {
        if (!clients || !clients.length) {
            return '<tr><td colspan="6" class="text-center text-tertiary py-8">暂无连接的客户端</td></tr>';
        }
        return clients.map(function (client) {
            return `
                <tr>
                    <td>${displayText(client.host)}</td>
                    <td>${displayText(client.port)}</td>
                    <td title="${displayText(client.subscribeText)}">${displayText(client.subscribeText)}</td>
                    <td>${formatTime(client.registerTime)}</td>
                    <td>${formatRelativeTime(client.lastHeartbeatTime)}</td>
                    <td>${displayText(client.queueCapacityText)}</td>
                </tr>`;
        }).join('');
    }

    function openLocalClientsDialog(id, name) {
        doPoster('/capture/local/clients', {id: id}, function (res) {
            if (!res.success) {
                bootGrowl(res.message || '加载客户端失败', 'danger');
                return;
            }
            var clients = res.data || [];
            var body = `
                <div class="group-dialog-body">
                    <table class="table">
                        <thead>
                        <tr>
                            <th>IP</th>
                            <th>端口</th>
                            <th>订阅信息</th>
                            <th>注册时间</th>
                            <th>心跳时间</th>
                            <th>队列容量</th>
                        </tr>
                        </thead>
                        <tbody>${renderClientRows(clients)}</tbody>
                    </table>
                </div>`;
            showConfirm({
                title: '客户端列表',
                body: body,
                size: 'max',
                showCancel: false,
                confirmText: '关闭',
                confirmType: 'info'
            });
        });
    }

    $('#captureTaskTableBody').off('click.viewLocalClients').on('click.viewLocalClients', '.js-view-local-clients', function () {
        var $btn = $(this);
        openLocalClientsDialog($btn.attr('data-task-id'), $btn.attr('data-task-name') || '');
    });

    /**
     * 多行单元格：标签 + 值。value 由调用方决定是否已转义。
     */
    function stackCell(lines) {
        if (!lines || !lines.length) {
            return '-';
        }
        var html = ['<div class="flex flex-col white-space-none text-xs">'];
        lines.forEach(function (line, index) {
            var cls = index === 0 ? '' : ' class="mt-1"';
            var titleAttr = line.title ? ' title="' + escapeHtml(line.title) + '"' : '';
            html.push('<div' + cls + titleAttr + '><span class="text-tertiary">' + escapeHtml(line.label)
                + '</span> ' + line.value + '</div>');
        });
        html.push('</div>');
        return html.join('');
    }

    function checkpointField(value) {
        if (value === null || value === undefined) {
            return '';
        }
        var text = String(value).trim();
        if (!text || text.toLowerCase() === 'null') {
            return '';
        }
        return text;
    }

    /**
     * 位点按字段分行，避免 scn/seq/block 挤在一列里被截断。
     */
    function renderCheckpointCell(task) {
        var checkpoint = task.checkpointDetail && typeof task.checkpointDetail === 'object'
            ? task.checkpointDetail
            : task.checkpoint;
        var lines = [];
        if (checkpoint && typeof checkpoint === 'object') {
            [
                ['scn', checkpoint.scn],
                ['seq', checkpoint.sequence],
                ['block', checkpoint.block],
                ['offset', checkpoint.offset],
                ['path', checkpoint.path]
            ].forEach(function (field) {
                var text = checkpointField(field[1]);
                if (text) {
                    lines.push({label: field[0], value: escapeHtml(text), title: text});
                }
            });
        }
        if (lines.length) {
            return stackCell(lines);
        }
        var text = task.checkpointText;
        if (!text || text === '-') {
            return '-';
        }
        return '<div class="white-space-none text-xs" title="' + escapeHtml(text) + '">' + escapeHtml(text) + '</div>';
    }

    /**
     * 关联同步任务只展示数量；有关联时可点进数据同步列表并按本采集任务筛选。
     */
    function renderMappingCountCell(task) {
        var count = Number(task.mappingCount);
        if (isNaN(count)) {
            count = Array.isArray(task.mappingNames) ? task.mappingNames.length : 0;
        }
        if (count <= 0) {
            return '0';
        }
        var id = escapeHtml(task.id || '');
        var title = escapeHtml(task.mappingNamesText || ('关联 ' + count + ' 个同步任务'));
        return '<a href="javascript:void(0)" class="text-primary hover:underline cursor-pointer" title="' + title + '"'
            + ' onclick="openMappingsByCaptureTask(\'' + id + '\')">' + count + '</a>';
    }

    function renderRemoteRow(task) {
        var subscribe = task.subscribeText;
        var subscribeValue = (!subscribe || subscribe === '-')
            ? '-'
            : escapeHtml(subscribe);
        var taskHtml = '<div class="flex flex-col white-space-none">'
            + '<div>' + displayText(task.name) + '</div>'
            + '<div class="mt-1 text-xs"><span class="text-tertiary">地址</span> ' + displayText(task.agentAddress) + '</div>'
            + '</div>';
        var statusHtml = '<div class="flex flex-col white-space-none">'
            + '<div>' + renderTaskStateText(task.state) + '</div>'
            + '<div class="mt-1 text-xs"><span class="text-tertiary">类型</span> ' + displayText(task.connectorType) + '</div>'
            + '<div class="mt-1 text-xs"><span class="text-tertiary">同步任务</span> ' + renderMappingCountCell(task) + '</div>'
            + '</div>';
        var runtimeHtml = stackCell([
            {label: '队列', value: displayText(task.queueCapacityText)},
            {label: '订阅', value: subscribeValue, title: (!subscribe || subscribe === '-') ? '' : subscribe},
            {label: '更新', value: escapeHtml(formatTime(task.updateTime))}
        ]);
        return '<tr>'
            + '<td>' + taskHtml + '</td>'
            + '<td>' + statusHtml + '</td>'
            + '<td>' + runtimeHtml + '</td>'
            + '<td>' + renderCheckpointCell(task) + '</td>'
            + '<td>' + renderActions(task) + '</td>'
            + '</tr>';
    }

    window.openMappingsByCaptureTask = function (captureTaskId) {
        try {
            if (captureTaskId) {
                localStorage.setItem('dbsyncer.mapping.captureTaskId', captureTaskId);
            } else {
                localStorage.removeItem('dbsyncer.mapping.captureTaskId');
            }
        } catch (e) {
            // ignore
        }
        doLoader('/mapping/list');
    };

    function renderRow(task, index) {
        if (captureType === 'captureRemote') {
            return renderRemoteRow(task, index);
        }
        return renderLocalRow(task, index);
    }

    $('#addCaptureTaskBtn').off('click').on('click', function () {
        doLoader(pageMeta.pageBase + '/page/add');
    });

    function refreshCaptureTaskList() {
        if (pagination) {
            pagination.doSearch({type: captureType}, pagination.currentPage);
        }
    }

    window.startCaptureTask = function (id) {
        if (isStarting(id)) {
            return;
        }
        markTaskStarting(id);
        doPoster('/capture/start', {id: id}, function (res) {
            if (res.success) {
                clearTaskStarting(id, false);
                refreshCaptureTaskList();
            } else {
                clearTaskStarting(id, true);
                bootGrowl(res.message || '启动失败', 'danger');
            }
        });
    };

    window.stopCaptureTask = function (id) {
        showConfirm({
            title: '停止采集任务',
            content: '确认停止该采集任务？',
            onConfirm: function () {
                doPoster('/capture/stop', {id: id}, function (res) {
                    if (res.success) {
                        refreshCaptureTaskList();
                    } else {
                        bootGrowl(res.message || '停止失败', 'danger');
                    }
                });
            }
        });
    };

    window.deleteCaptureTask = function (id) {
        showConfirm({
            title: '删除采集任务',
            content: '确认删除该采集任务？删除后不可恢复。',
            onConfirm: function () {
                doPoster('/capture/remove', {id: id}, function (res) {
                    if (res.success) {
                        refreshCaptureTaskList();
                    } else {
                        bootGrowl(res.message || '删除失败', 'danger');
                    }
                });
            }
        });
    };

    window.backIndexPage = function () {
        doLoader(pageMeta.listUrl);
    };

    pagination = new PaginationManager({
        requestUrl: '/capture/query',
        tableBodySelector: '#captureTaskTableBody',
        renderRow: renderRow,
        storageKey: 'capture-list-' + captureType,
        params: {type: captureType},
        refreshCompleted: function () {
            if (window.DBSPermission) {
                DBSPermission.apply('#mainContent');
            }
        }
    });

    if (typeof PageRefreshManager !== 'undefined' && PageRefreshManager.register) {
        PageRefreshManager.register(refreshCaptureTaskList);
    }
})(window);
