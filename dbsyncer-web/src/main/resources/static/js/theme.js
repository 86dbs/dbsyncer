/**
 * 顶栏主题：白天 / 夜晚 / 跟随系统。
 * 偏好存在 localStorage 的 dbsyncer.theme，页面配色由 html[data-theme] 决定。
 */
(function (window) {
    'use strict';

    var STORAGE_KEY = 'dbsyncer.theme';
    var media = window.matchMedia ? window.matchMedia('(prefers-color-scheme: dark)') : null;

    function readMode() {
        try {
            var saved = localStorage.getItem(STORAGE_KEY);
            if (saved === 'light' || saved === 'dark' || saved === 'auto') {
                return saved;
            }
        } catch (e) {
            // 读不到已保存偏好时跟随系统
        }
        return 'auto';
    }

    function resolveTheme(mode) {
        if (mode === 'dark') {
            return 'dark';
        }
        if (mode === 'auto') {
            return media && media.matches ? 'dark' : 'light';
        }
        return 'light';
    }

    function applyCharts() {
        if (typeof Chart === 'undefined' || typeof Chart.getChart !== 'function') {
            return;
        }
        var dark = document.documentElement.getAttribute('data-theme') === 'dark';
        var tick = dark ? '#c9c9c9' : '#595959';
        var grid = dark ? 'rgba(255, 255, 255, 0.08)' : 'rgba(0, 0, 0, 0.06)';
        Chart.defaults.color = tick;
        Chart.defaults.borderColor = grid;
        var canvases = document.querySelectorAll('canvas');
        for (var i = 0; i < canvases.length; i++) {
            var chart = Chart.getChart(canvases[i]);
            if (!chart || !chart.options) {
                continue;
            }
            if (chart.options.plugins && chart.options.plugins.legend) {
                chart.options.plugins.legend.labels = chart.options.plugins.legend.labels || {};
                chart.options.plugins.legend.labels.color = tick;
            }
            if (chart.options.scales) {
                Object.keys(chart.options.scales).forEach(function (key) {
                    var scale = chart.options.scales[key];
                    if (!scale) {
                        return;
                    }
                    scale.ticks = scale.ticks || {};
                    scale.ticks.color = tick;
                    if (scale.grid && scale.grid.display !== false) {
                        scale.grid.color = grid;
                    }
                });
            }
            chart.update('none');
        }
    }

    function paint(mode) {
        var theme = resolveTheme(mode);
        var root = document.documentElement;
        root.setAttribute('data-theme', theme);
        root.setAttribute('data-theme-mode', mode);

        var icon = document.getElementById('themeModeIcon');
        if (icon) {
            var iconClass = mode === 'dark' ? 'fa-moon-o' : (mode === 'auto' ? 'fa-desktop' : 'fa-sun-o');
            icon.className = 'fa ' + iconClass;
        }
        var toggle = document.getElementById('themeToggle');
        if (toggle) {
            var titles = {light: '白天', dark: '夜晚', auto: '跟随系统'};
            toggle.title = titles[mode] || '主题';
        }
        var choices = document.querySelectorAll('[data-theme-choice]');
        for (var i = 0; i < choices.length; i++) {
            var selected = choices[i].getAttribute('data-theme-choice') === mode;
            if (selected) {
                choices[i].classList.add('is-active');
            } else {
                choices[i].classList.remove('is-active');
            }
        }
        applyCharts();
        if (typeof window.watermark === 'function') {
            window.watermark(true);
        }
    }

    function setMode(mode) {
        if (mode !== 'light' && mode !== 'dark' && mode !== 'auto') {
            return;
        }
        try {
            localStorage.setItem(STORAGE_KEY, mode);
        } catch (e) {
            // 无法持久化时仍切换当前页
        }
        paint(mode);
    }

    function bind() {
        paint(readMode());
        // 顶栏下拉会在按钮上 stopPropagation，监听必须挂在选项按钮本身
        var choices = document.querySelectorAll('#themeDropdownMenu [data-theme-choice]');
        for (var i = 0; i < choices.length; i++) {
            choices[i].addEventListener('click', function (event) {
                var mode = this.getAttribute('data-theme-choice');
                if (!mode) {
                    return;
                }
                event.preventDefault();
                setMode(mode);
            });
        }
        if (!media) {
            return;
        }
        var onSchemeChange = function () {
            if (readMode() === 'auto') {
                paint('auto');
            }
        };
        if (media.addEventListener) {
            media.addEventListener('change', onSchemeChange);
        } else if (media.addListener) {
            media.addListener(onSchemeChange);
        }
    }

    window.DBSTheme = {
        setMode: setMode,
        getMode: readMode
    };

    // 本文件放在样式之前加载，先写上 data-theme，避免夜间模式先闪成白天
    paint(readMode());

    if (document.readyState === 'loading') {
        document.addEventListener('DOMContentLoaded', bind);
    } else {
        bind();
    }
})(window);
