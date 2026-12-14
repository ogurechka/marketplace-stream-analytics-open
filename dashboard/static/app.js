"use strict";

// ==================================================
// 01. STATE AND FORMATTERS
// ==================================================

const $ = id => document.getElementById(id);

const state = {
    report: null,
    profile: "LOW",
    runId: null,
    week: null
};

const profiles = ["LOW", "MEDIUM", "HIGH"];

const colors = [
    "#202020",
    "#087F45",
    "#C6402C",
    "#EAB308"
];

const numberFormat = new Intl.NumberFormat("ru-RU", {
    maximumFractionDigits: 2
});

function formatNumber(value) {
    return value == null
        ? "—"
        : numberFormat.format(value);
}

function formatDate(epoch) {
    return new Date(epoch * 1000)
        .toLocaleDateString("ru-RU", {
            day: "2-digit",
            month: "2-digit",
            timeZone: "UTC"
        });
}

function setText(id, value) {
    $(id).textContent = value;
}

// ==================================================
// 02. API CONNECTION
// ==================================================

function setConnection(online) {
    $("connection-dot").className =
        "connection-dot " +
        (online ? "online" : "offline");
    setText(
        "connection-status",
        online ? "API подключён" : "Нет соединения"
    );
}

async function refreshReport() {
    try {
        const response = await fetch("/api/report", {
            cache: "no-store"
        });
        if (!response.ok) {
            throw new Error(`HTTP ${response.status}`);
        }
        state.report = await response.json();
        render();
        setConnection(true);
    } catch (error) {
        setConnection(false);
        console.error(error);
    } finally {
        // Следующий запрос только после завершения текущего
        setTimeout(refreshReport, 2000);
    }
}

// ==================================================
// 03. EXPERIMENT SELECTION
// ==================================================

function getSelectedRun() {
    const runs = (state.report?.runs ?? [])
        .filter(run => run.load_profile === state.profile);
    const selected = runs.find(
        run => run.run_id === state.runId
    ) ?? runs[0] ?? null;
    state.runId = selected?.run_id ?? null;
    return selected;
}

function updateSelect(select, options, selected) {
    const signature = JSON.stringify(options);
    if (select.dataset.options !== signature) {
        select.replaceChildren();
        for (const option of options) {
            const element = document.createElement("option");
            element.value = option.value;
            element.textContent = option.label;
            select.append(element);
        }
        select.dataset.options = signature;
    }
    select.disabled = options.length === 0;
    if (!options.length) {
        const option = document.createElement("option");
        option.textContent = "Нет данных";
        select.replaceChildren(option);
    } else {
        select.value = String(selected);
    }
}

function renderRunSelector() {
    const runs = (state.report?.runs ?? [])
        .filter(run => run.load_profile === state.profile);
    updateSelect(
        $("run-select"),
        runs.map(run => ({
            value: run.run_id,
            label: new Date(
                run.metrics.first_sent_at_ms
            ).toLocaleString("ru-RU")
        })),
        state.runId
    );
}

document.querySelectorAll(".tab").forEach(button => {
    button.addEventListener("click", () => {
        state.profile = button.dataset.profile;
        state.runId = null;
        state.week = null;
        document.querySelectorAll(".tab").forEach(tab => {
            const active =
                tab.dataset.profile === state.profile;
            tab.classList.toggle("active", active);
            tab.setAttribute("aria-pressed", active);
        });
        render();
    });
});

$("run-select").addEventListener("change", event => {
    state.runId = event.target.value;
    state.week = null;
    render();
});

$("week-select").addEventListener("change", event => {
    state.week = Number(event.target.value);
    render();
});

// ==================================================
// 04. KPI AND PROCESSING METRICS
// ==================================================

function renderMetrics(run) {
    const summary = run?.summary ?? {};
    const metrics = run?.metrics ?? {};
    const rate =
        state.report?.load_profiles?.[state.profile];
    setText(
        "target-rate",
        `Целевая интенсивность: ${formatNumber(rate)} событий/с`
    );
    const status = $("run-status");
    if (!run) {
        status.className = "status status-neutral";
        status.textContent = "Ожидание данных";
    } else if (run.completed) {
        status.className = "status status-success";
        status.textContent = "Контрольный объём получен";
    } else {
        status.className = "status status-warning";
        status.textContent = "Прогон не завершён";
    }
    setText("total-revenue",
        formatNumber(summary.revenue));
    setText("unique-orders",
        formatNumber(summary.unique_orders));
    setText("units-sold",
        formatNumber(summary.units_sold));
    setText("processed-events",
        formatNumber(metrics.processed_events));
    setText("expected-events",
        `Контрольный объём: ${formatNumber(metrics.expected_events)}`);
    setText("throughput",
        formatNumber(metrics.effective_throughput));
    setText("avg-latency",
        formatNumber(metrics.avg_latency_ms));
    setText("p95-latency",
        formatNumber(metrics.p95_latency_ms));
    setText("duration",
        formatNumber(metrics.duration_sec));
    setText("completeness",
        `${formatNumber(metrics.completeness_pct)} %`);
    const progress = $("progress-bar");
    progress.value = Math.min(
        100, Math.max(0, metrics.completeness_pct ?? 0)
    );
    progress.classList.toggle(
        "complete", Boolean(run?.completed)
    );
    let note = "Ожидание завершения прогона";
    if (run?.completed) {
        note = "Контрольное количество событий получено. " +
            "Корректность агрегатов проверяется отдельно.";
    }
    if (metrics.negative_latency_count > 0) {
        note += " Обнаружены отрицательные задержки.";
    }
    setText("quality-note", note);
}

// ==================================================
// 05. TABLE COMPONENTS
// ==================================================

function appendRow(body, values) {
    const row = document.createElement("tr");
    for (const value of values) {
        const cell = document.createElement("td");
        if (typeof value === "object" && value !== null) {
            cell.textContent = value.text;
            cell.className = value.className ?? "";
        } else {
            cell.textContent = value ?? "—";
        }
        row.append(cell);
    }
    body.append(row);
}

function numeric(value) {
    return {
        text: formatNumber(value),
        className: "numeric"
    };
}

function emptyTable(body, columns, message) {
    body.replaceChildren();
    const row = document.createElement("tr");
    const cell = document.createElement("td");
    cell.colSpan = columns;
    cell.className = "empty-state";
    cell.textContent = message;
    row.append(cell);
    body.append(row);
}

function renderTrends(run) {
    const body = $("trends-body");
    const trends = [...(run?.trends ?? [])].sort(
        (a, b) =>
            b.window_start - a.window_start ||
            a.product_id.localeCompare(b.product_id)
    );
    setText(
        "trend-note",
        run?.completed
            ? "Анализ последовательных недель"
            : "Сигналы предварительные"
    );
    if (!trends.length) {
        emptyTable(
            body, 5, "Недостаточно данных"
        );
        return;
    }
    body.replaceChildren();
    for (const trend of trends) {
        const change = trend.change_pct;
        const changeText = change == null
            ? "—"
            : `${change > 0 ? "+" : ""}${formatNumber(change)} %`;
        appendRow(body, [
            trend.product_id,
            formatDate(trend.window_start),
            numeric(trend.units_sold),
            {
                text: changeText,
                className: "numeric " +
                    (change > 0 ? "positive" :
                     change < 0 ? "negative" : "")
            }
        ]);
        const cell = document.createElement("td");
        const badge = document.createElement("span");
        badge.className =
            `status status-${trend.signal.toLowerCase()}`;
        badge.textContent = trend.signal;
        cell.append(badge);
        body.lastElementChild.append(cell);
    }
}

function renderProducts(run) {
    const body = $("products-body");
    const products = run?.top_products ?? [];
    const weeks = [...new Set(
        products.map(row => row.window_start)
    )].sort((a, b) => a - b);
    if (!weeks.includes(state.week)) {
        state.week = weeks.at(-1) ?? null;
    }
    updateSelect(
        $("week-select"),
        weeks.map(week => ({
            value: String(week),
            label: formatDate(week)
        })),
        state.week
    );
    const selected = products
        .filter(row => row.window_start === state.week)
        .sort((a, b) => a.rank - b.rank);
    if (!selected.length) {
        emptyTable(body, 6, "Ожидание данных");
        return;
    }
    body.replaceChildren();
    for (const product of selected) {
        appendRow(body, [
            product.rank,
            product.product_id,
            product.product_category,
            numeric(product.units_sold),
            numeric(product.unique_orders),
            numeric(product.revenue)
        ]);
    }
}

function renderComparison() {
    const body = $("comparison-body");
    const runs = state.report?.runs ?? [];
    const completed = profiles.map(profile =>
        runs.find(run =>
            run.load_profile === profile &&
            run.completed
        )
    );
    if (!completed.some(Boolean)) {
        emptyTable(
            body, 6, "Эксперименты ещё не завершены"
        );
        return;
    }
    body.replaceChildren();
    completed.forEach((run, index) => {
        const m = run?.metrics ?? {};
        appendRow(body, [
            profiles[index],
            numeric(m.processed_events),
            numeric(m.effective_throughput),
            numeric(m.avg_latency_ms),
            numeric(m.p95_latency_ms),
            numeric(m.completeness_pct)
        ]);
    });
}

// ==================================================
// 06. SVG CHART COMPONENTS
// ==================================================

const SVG_NS = "http://www.w3.org/2000/svg";

function svgElement(name, attributes = {}, text = null) {
    const element = document.createElementNS(
        SVG_NS, name
    );
    for (const [key, value] of Object.entries(attributes)) {
        element.setAttribute(key, value);
    }
    if (text !== null) {
        element.textContent = text;
    }
    return element;
}

function emptyChart(container) {
    const message = document.createElement("p");
    message.className = "empty-state";
    message.textContent = "Ожидание данных";
    container.replaceChildren(message);
}

function createChart(container, weeks, maxValue) {
    const width = 640;
    const height = 280;
    const left = 72;
    const right = 16;
    const top = 16;
    const bottom = 40;
    const plotWidth = width - left - right;
    const plotHeight = height - top - bottom;
    const max = Math.max(
        4, Math.ceil(maxValue / 4) * 4
    );
    const svg = svgElement("svg", {
        viewBox: `0 0 ${width} ${height}`,
        role: "img"
    });
    const step = plotWidth / weeks.length;
    const x = index =>
        left + step * (index + 0.5);
    const y = value =>
        top + plotHeight * (1 - value / max);
    // Горизонтальные линии сетки
    for (let i = 0; i <= 4; i++) {
        const value = max * i / 4;
        svg.append(
            svgElement("line", {
                x1: left,
                y1: y(value),
                x2: width - right,
                y2: y(value),
                stroke: "#DEDEDC",
                "stroke-dasharray": "3 4"
            }),
            svgElement("text", {
                x: left - 12,
                y: y(value) + 4,
                "text-anchor": "end"
            }, formatNumber(value))
        );
    }
    // Подписи недель
    weeks.forEach((week, index) => {
        svg.append(svgElement("text", {
            x: x(index),
            y: height - 12,
            "text-anchor": "middle"
        }, formatDate(week)));
    });
    container.replaceChildren(svg);
    return {svg, x, y, step};
}

// ==================================================
// 07. DEMAND CHART
// ==================================================

function renderDemandChart(run) {
    const container = $("demand-chart");
    const legend = $("demand-legend");
    legend.replaceChildren();
    const products = run?.products ?? [];
    if (!products.length) {
        emptyChart(container);
        return;
    }
    const weeks = [...new Set(
        products.map(row => row.window_start)
    )].sort((a, b) => a - b);
    const ids = [...new Set(
        products.map(row => row.product_id)
    )].sort();
    const maxValue = Math.max(
        ...products.map(row => row.units_sold)
    );
    const {svg, x, y} = createChart(
        container, weeks, maxValue
    );
    svg.setAttribute(
        "aria-label", "Продажи товаров по неделям"
    );
    ids.forEach((id, seriesIndex) => {
        const color = colors[seriesIndex % colors.length];
        const values = new Map(
            products
                .filter(row => row.product_id === id)
                .map(row => [
                    row.window_start,
                    row.units_sold
                ])
        );
        let path = "";
        let previousExists = false;
        weeks.forEach((week, index) => {
            if (!values.has(week)) {
                previousExists = false;
                return;
            }
            const value = values.get(week);
            path +=
                `${previousExists ? "L" : "M"}` +
                `${x(index)} ${y(value)} `;
            previousExists = true;
        });
        svg.append(svgElement("path", {
            d: path,
            fill: "none",
            stroke: color,
            "stroke-width": 2.5
        }));
        weeks.forEach((week, index) => {
            if (!values.has(week)) return;
            const value = values.get(week);
            const point = svgElement("circle", {
                cx: x(index),
                cy: y(value),
                r: 4,
                fill: color
            });
            point.append(svgElement(
                "title", {},
                `${id}: ${value} ед.`
            ));
            svg.append(point);
        });
        const item = document.createElement("span");
        const swatch = document.createElement("span");
        item.className = "legend-item";
        swatch.className = "legend-color";
        swatch.style.backgroundColor = color;
        item.append(swatch, id);
        legend.append(item);
    });
}

// ==================================================
// 08. REVENUE CHART
// ==================================================

function renderRevenueChart(run) {
    const container = $("revenue-chart");
    const sales = run?.sales ?? [];
    if (!sales.length) {
        emptyChart(container);
        return;
    }
    const totals = new Map();
    for (const row of sales) {
        const previous =
            totals.get(row.window_start) ?? 0;
        totals.set(
            row.window_start,
            previous + row.revenue_cents
        );
    }
    const weeks = [...totals.keys()].sort(
        (a, b) => a - b
    );
    const maxValue = Math.max(
        ...[...totals.values()].map(value => value / 100)
    );
    const {svg, x, y, step} = createChart(
        container, weeks, maxValue
    );
    svg.setAttribute(
        "aria-label", "Недельная выручка"
    );
    const barWidth = Math.min(48, step * 0.65);
    weeks.forEach((week, index) => {
        const value = totals.get(week) / 100;
        const bar = svgElement("rect", {
            x: x(index) - barWidth / 2,
            y: y(value),
            width: barWidth,
            height: Math.max(0, y(0) - y(value)),
            fill: "#C6402C"
        });
        bar.append(svgElement(
            "title", {}, formatNumber(value)
        ));
        svg.append(bar);
    });
}

// ==================================================
// 09. MAIN RENDER
// ==================================================

function render() {
    const run = getSelectedRun();
    if (state.report?.updated_at) {
        setText(
            "updated-at",
            new Date(
                state.report.updated_at
            ).toLocaleTimeString("ru-RU")
        );
    }
    renderRunSelector();
    renderMetrics(run);
    renderDemandChart(run);
    renderRevenueChart(run);
    renderTrends(run);
    renderProducts(run);
    renderComparison();
}

// ==================================================
// 10. START
// ==================================================

render();
refreshReport();
