const root = document.getElementById("research-content");
const page = window.location.pathname;

const number = (value, digits = 0) =>
    value === null || value === undefined
        ? "—"
        : Number(value).toLocaleString("ru-RU", {
            maximumFractionDigits: digits
        });

function formatDate(value) {
    if (value === null || value === undefined) {
        return "—";
    }
    if (typeof value === "number") {
        return new Date(value * 1000)
            .toISOString().slice(0, 10);
    }
    return String(value).slice(0, 10);
}

function element(tag, className, text) {
    const node = document.createElement(tag);
    if (className) {
        node.className = className;
    }
    if (text !== undefined) {
        node.textContent = text;
    }
    return node;
}

function heading(title, description) {
    document.getElementById("page-title")
        .textContent = title;
    document.getElementById("page-description")
        .textContent = description;
}

function kpis(items) {
    const grid = element(
        "section",
        "kpi-grid"
    );
    if (items.length === 6) {
        grid.classList.add("cols-3");
    }
    items.forEach(([label, value]) => {
        const card = element("article", "kpi");
        card.append(
            element("span", "kpi-label", label),
            element("strong", "kpi-value", value)
        );
        grid.append(card);
    });
    root.append(grid);
}

function panel(title) {
    const box = element("section", "section");
    const heading = element("div", "section-heading");
    heading.append(element("h2", "", title));
    box.append(heading);
    root.append(box);
    return box;
}

function table(title, columns, rows) {
    const box = panel(title);
    const wrap = element("div", "table-wrapper");
    const tableNode = element("table");
    const thead = element("thead");
    const header = element("tr");
    columns.forEach(column => {
        header.append(element("th", "", column));
    });
    thead.append(header);
    const tbody = element("tbody");
    rows.forEach(values => {
        const row = element("tr");
        values.forEach(value => {
            const cell = element("td", "", value);
            if (
                ["GROWTH", "DECLINE",
                 "STABLE", "SPIKE"].includes(value)
            ) {
                cell.replaceChildren(element("span", "status status-" + value.toLowerCase(), value));
            }
            if (value === "PASS" || value === "FAIL") {
                cell.replaceChildren(element("span", "status status-" + (value === "PASS" ? "success" : "error"), value));
            }
            row.append(cell);
        });
        tbody.append(row);
    });
    tableNode.append(thead, tbody);
    wrap.append(tableNode);
    box.append(wrap);
    return box;
}

/* ===== SVG CHARTS ===== */

function svgElement(tag, attributes = {}) {
    const node = document.createElementNS(
        "http://www.w3.org/2000/svg",
        tag
    );
    Object.entries(attributes).forEach(
        ([key, value]) => {
            node.setAttribute(key, value);
        }
    );
    return node;
}

function lineChart(container, points, color) {
    if (!points.length) {
        container.append(
            element("p", "", "Нет данных")
        );
        return;
    }
    const width = 640;
    const height = 260;
    const left = 78;
    const right = 20;
    const top = 20;
    const bottom = 38;
    const plotWidth = width - left - right;
    const plotHeight = height - top - bottom;
    const svg = svgElement("svg", {
        viewBox: `0 0 ${width} ${height}`,
        role: "img"
    });
    const maxValue = Math.max(
        1,
        ...points.map(p => p.value)
    );
    const step = Math.pow(
        10,
        Math.floor(Math.log10(maxValue / 4))
    );
    const upper = Math.ceil(
        maxValue / step
    ) * step;
    const times = points.map(
        p => Date.parse(p.date + "T00:00:00Z")
    );
    const first = Math.min(...times);
    const last = Math.max(...times);
    const getX = i =>
        left + (
            (times[i] - first) /
            Math.max(last - first, 1)
        ) * plotWidth;
    const getY = value =>
        top + plotHeight -
        value / upper * plotHeight;
    // Горизонтальные линии и шкала Y
    for (let i = 0; i <= 4; i++) {
        const value = upper * i / 4;
        const y = getY(value);
        svg.append(svgElement("line", {
            x1: left,
            x2: width - right,
            y1: y,
            y2: y,
            stroke: "var(--border)"
        }));
        const label = svgElement("text", {
            x: left - 12,
            y: y + 4,
            "text-anchor": "end"
        });
        label.textContent = number(value, 2);
        svg.append(label);
    }
    // Линия динамики
    const path = points.map((point, i) => {
        const gap = i > 0 &&
            times[i] - times[i - 1] > 604800000;
        const command = i === 0 || gap
            ? "M"
            : "L";
        return `${command}${getX(i)},${getY(point.value)}`;
    }).join(" ");
    svg.append(svgElement("path", {
        d: path,
        fill: "none",
        stroke: color,
        "stroke-width": 2,
        "stroke-linejoin": "round"
    }));
    // Точки и подсказки
    points.forEach((point, i) => {
        const dot = svgElement("circle", {
            cx: getX(i),
            cy: getY(point.value),
            r: 2.5,
            fill: color
        });
        const tooltip = svgElement("title");
        tooltip.textContent =
            point.date + ": " +
            number(point.value, 2);
        dot.append(tooltip);
        svg.append(dot);
    });
    // Шкала X
    const tickCount = Math.min(5, points.length);
    for (let i = 0; i < tickCount; i++) {
        const index = Math.round(
            i * (points.length - 1) /
            Math.max(tickCount - 1, 1)
        );
        const label = svgElement("text", {
            x: getX(index),
            y: height - 12,
            "text-anchor": "middle"
        });
        label.textContent = points[index].date
            .slice(2)
            .split("-")
            .reverse()
            .join(".");
        svg.append(label);
    }
    const chart = element("div", "chart");
    chart.append(svg);
    container.append(chart);
}

/* ===== HISTORY CHARTS ===== */

function renderHistoryCharts(data) {
    const weekly = new Map();
    data.products.forEach(row => {
        const date = formatDate(row.week_start);
        if (!weekly.has(date)) {
            weekly.set(date, {
                date: date,
                units: 0,
                revenue: 0
            });
        }
        const week = weekly.get(date);
        week.units += Number(row.units_sold);
        week.revenue += Number(row.revenue);
    });
    const points = [...weekly.values()]
        .sort((a, b) =>
            a.date.localeCompare(b.date)
        );
    const grid = element(
        "div",
        "charts-grid"
    );
    const definitions = [
        {
            title: "Недельная динамика выручки",
            unit: "Денежные единицы",
            key: "revenue",
            color: "#C6402C"
        },
        {
            title: "Недельная динамика продаж",
            unit: "Количество единиц",
            key: "units",
            color: "#202020"
        }
    ];
    definitions.forEach(item => {
        const box = element(
            "section",
            "chart-panel"
        );
        box.append(
            element("h2", "", item.title),
            element("p", "caption", item.unit)
        );
        lineChart(
            box,
            points.map(row => ({
                date: row.date,
                value: row[item.key]
            })),
            item.color
        );
        grid.append(box);
    });
    root.append(grid);
}

function renderSignalDistribution(data) {
    const box = panel(
        "Распределение сигналов спроса"
    );
    const signals = [
        ["STABLE", "#909090"],
        ["GROWTH", "#087F45"],
        ["DECLINE", "#C6402C"],
        ["SPIKE", "#EAB308"]
    ];
    const total = signals.reduce(
        (sum, [name]) =>
            sum + Number(
                data.signal_counts[name] || 0
            ),
        0
    );
    const bar = element(
        "div",
        "signal-distribution"
    );
    const legend = element(
        "div",
        "chart-legend"
    );
    signals.forEach(([name, color]) => {
        const count = Number(
            data.signal_counts[name] || 0
        );
        const percent = total
            ? count / total * 100
            : 0;
        const segment = element("div");
        segment.style.width = percent + "%";
        segment.style.background = color;
        segment.title =
            `${name}: ${count} (${percent.toFixed(1)}%)`;
        bar.append(segment);
        const item = element(
            "div",
            "legend-item"
        );
        const marker = element(
            "span",
            "legend-color"
        );
        marker.style.background = color;
        item.append(
            marker,
            element("span", "", name),
            element("strong", "", number(count)),
            element(
                "span",
                "caption",
                number(percent, 1) + "%"
            )
        );
        legend.append(item);
    });
    box.append(
        element(
            "p",
            "caption",
            "Всего классифицированных наблюдений: " +
            number(total)
        ),
        bar,
        legend
    );
}

/* ===== HISTORICAL ANALYTICS ===== */

function renderHistoryTrendTable(data) {
    const rows = data.trends;
    const box = table("Классификация динамики спроса",
        ["Неделя", "Товар", "Категория", "Продано единиц", "Сигнал"],
        rows.map(row => [formatDate(row.week_start), row.product_id,
            row.product_category, number(row.units_sold), row.signal]));
    const filters = element("div", "controls");
    const search = element("input");
    search.type = "search";
    search.placeholder = "Введите Product ID";
    const category = element("select");
    const signal = element("select");
    const categories = [...new Set(rows.map(row => row.product_category).filter(Boolean))].sort();
    category.append(new Option("Все категории", ""), ...categories.map(v => new Option(v, v)));
    signal.append(new Option("Все сигналы", ""), ...["GROWTH", "DECLINE", "SPIKE", "STABLE"].map(v => new Option(v, v)));
    function field(label, control, id) {
        control.id = id;
        const wrapper = element("div", "field");
        const caption = element("label", "", label);
        caption.htmlFor = id;
        wrapper.append(caption, control);
        return wrapper;
    }
    filters.append(field("Идентификатор товара", search, "history-product-search"),
        field("Категория", category, "history-category"), field("Сигнал спроса", signal, "history-signal"));
    const toolbar = element("div", "toolbar");
    const count = element("span", "caption");
    count.setAttribute("role", "status");
    const reset = element("button", "text-button", "Сбросить фильтры");
    reset.type = "button";
    toolbar.append(count, reset);
    const wrap = box.querySelector(".table-wrapper");
    box.insertBefore(filters, wrap);
    box.insertBefore(toolbar, wrap);
    const tableRows = box.querySelectorAll("tbody tr");
    function applyFilters() {
        const query = search.value.trim().toLowerCase();
        let visible = 0;
        rows.forEach((row, i) => {
            const matches = String(row.product_id).toLowerCase().includes(query)
                && (!category.value || row.product_category === category.value)
                && (!signal.value || row.signal === signal.value);
            tableRows[i].hidden = !matches;
            if (matches) visible++;
        });
        count.textContent = `Найдено наблюдений: ${number(visible)} из ${number(rows.length)}`;
    }
    search.addEventListener("input", applyFilters);
    category.addEventListener("change", applyFilters);
    signal.addEventListener("change", applyFilters);
    reset.addEventListener("click", () => {
        search.value = category.value = signal.value = "";
        applyFilters();
    });
    applyFilters();
}

function renderHistory(data) {
    const s = data.summary;
    heading(
        "Историческая аналитика",
        "Реальные данные Olist · " +
        formatDate(s.period_start) + " — " +
        formatDate(s.period_end)
    );
    kpis([
        ["Выручка, ден. ед.", number(s.revenue, 2)],
        ["Уникальные заказы", number(s.unique_orders)],
        ["Продано единиц", number(s.units_sold)],
        ["Уникальные товары", number(s.unique_products)],
        ["Продавцы", number(s.unique_sellers)],
        ["Обработано событий", number(s.event_count)]
    ]);
    kpis(
        ["GROWTH", "DECLINE", "SPIKE", "STABLE"]
            .map(signal => [
                signal,
                number(data.signal_counts[signal])
            ])
    );
    renderHistoryCharts(data);
    renderSignalDistribution(data);
    const totals = new Map();
    data.products.forEach(row => {
        const id = row.product_id;
        if (!totals.has(id)) {
            totals.set(id, {
                id: id,
                category: row.product_category,
                units: 0,
                revenue: 0
            });
        }
        const product = totals.get(id);
        product.units += Number(row.units_sold);
        product.revenue += Number(row.revenue);
    });
    const top = [...totals.values()]
        .sort((a, b) =>
            b.units - a.units ||
            b.revenue - a.revenue
        )
        .slice(0, 10);
    table(
        "Топ-10 товаров по объёму продаж",
        ["Товар", "Категория", "Единиц", "Выручка"],
        top.map(row => [
            row.id,
            row.category,
            number(row.units),
            number(row.revenue, 2)
        ])
    );
    renderHistoryTrendTable(data);
}

/* ===== EXPERIMENT CHARTS ===== */

function groupedBarChart(container, rows, series) {
    const width = 640;
    const height = 300;
    const left = 78;
    const right = 20;
    const top = 24;
    const bottom = 40;
    const plotWidth = width - left - right;
    const plotHeight = height - top - bottom;
    const svg = svgElement("svg", {
        viewBox: `0 0 ${width} ${height}`,
        role: "img"
    });
    const values = rows.map(row =>
        series.map(item => ({
            mean: Number(
                row[item.mean]
            ),
            std: item.std
                ? Number(row[item.std])
                : 0
        }))
    );
    const measurements = values.flat();
    if (measurements.some(item =>
        !Number.isFinite(item.mean) ||
        !Number.isFinite(item.std) ||
        item.std < 0
    )) {
        container.append(
            element("p", "", "Некорректные данные")
        );
        return;
    }
    const maximum = Math.max(
        1,
        ...measurements.map(
            item => item.mean + item.std
        )
    );
    const minimum = Math.min(
        0,
        ...measurements.map(
            item => item.mean - item.std
        )
    );
    const upper = maximum * 1.12;
    const lower = minimum * 1.12;
    const getY = value =>
        top + plotHeight -
        (value - lower) /
        (upper - lower) * plotHeight;
    const baseline = getY(0);
    const groupWidth =
        plotWidth / rows.length;
    const barWidth = Math.min(
        40,
        groupWidth / (series.length + 2)
    );
    // Шкала Y
    for (let i = 0; i <= 4; i++) {
        const value =
            lower + (upper - lower) * i / 4;
        const y = getY(value);
        svg.append(svgElement("line", {
            x1: left,
            x2: width - right,
            y1: y,
            y2: y,
            stroke: "var(--border)"
        }));
        const label = svgElement("text", {
            x: left - 12,
            y: y + 4,
            "text-anchor": "end"
        });
        label.textContent = number(value, 1);
        svg.append(label);
    }
    svg.append(svgElement("line", {
        x1: left,
        x2: width - right,
        y1: baseline,
        y2: baseline,
        stroke: "var(--text-secondary)"
    }));
    // Группы столбцов
    rows.forEach((row, i) => {
        const center =
            left + groupWidth * (i + 0.5);
        series.forEach((item, j) => {
            const { mean, std } = values[i][j];
            const x = center +
                (j - (series.length - 1) / 2)
                * barWidth;
            const y = getY(mean);
            const rect = svgElement("rect", {
                x: x - barWidth * 0.4,
                y: Math.min(y, baseline),
                width: barWidth * 0.8,
                height: Math.abs(baseline - y),
                fill: item.color
            });
            const tooltip = svgElement("title");
            tooltip.textContent =
                row.load_profile + " · " +
                item.label + ": " +
                number(mean, 2) +
                (item.std
                    ? " ± " + number(std, 2)
                    : "");
            rect.append(tooltip);
            svg.append(rect);
            // Стандартное отклонение
            if (item.std) {
                const high = getY(mean + std);
                const low = getY(mean - std);
                svg.append(svgElement("line", {
                    x1: x,
                    x2: x,
                    y1: high,
                    y2: low,
                    stroke: "#202020",
                    "stroke-width": 1.4
                }));
                [high, low].forEach(position => {
                    svg.append(svgElement("line", {
                        x1: x - 5,
                        x2: x + 5,
                        y1: position,
                        y2: position,
                        stroke: "#202020",
                        "stroke-width": 1.4
                    }));
                });
            }
        });
        // Подпись группы
        const label = svgElement("text", {
            x: center,
            y: height - 12,
            "text-anchor": "middle"
        });
        label.textContent = row.load_profile;
        svg.append(label);
    });
    const chart = element("div", "chart");
    chart.append(svg);
    container.append(chart);
    // Легенда
    const legend = element(
        "div",
        "chart-legend"
    );
    series.forEach(item => {
        const entry = element(
            "div",
            "legend-item"
        );
        const marker = element(
            "span",
            "legend-color"
        );
        marker.style.background = item.color;
        entry.append(
            marker,
            element("span", "", item.label)
        );
        legend.append(entry);
    });
    container.append(legend);
}

function renderExperimentCharts(data) {
    const profiles = [
        "LOW", "MEDIUM", "HIGH"
    ];
    const rows = profiles.map(profile =>
        data.performance.find(
            row => row.load_profile === profile
        )
    );
    if (rows.some(row => !row)) {
        return;
    }
    const definitions = [
        {
            title: "Пропускная способность",
            unit: "Событий/с",
            series: [
                {
                    label: "Заданная интенсивность",
                    mean: "target_rate",
                    color: "#A0A0A0"
                },
                {
                    label: "Интенсивность отправки",
                    mean: "send_rate_mean",
                    std: "send_rate_std",
                    color: "#202020"
                },
                {
                    label: "Throughput",
                    mean: "throughput_mean",
                    std: "throughput_std",
                    color: "#C6402C"
                }
            ]
        },
        {
            title: "Задержка обработки",
            unit: "Миллисекунды",
            series: [
                {
                    label: "Средняя задержка",
                    mean: "mean_latency_ms_mean",
                    std: "mean_latency_ms_std",
                    color: "#202020"
                },
                {
                    label: "P50",
                    mean: "p50_latency_ms_mean",
                    std: "p50_latency_ms_std",
                    color: "#A0A0A0"
                },
                {
                    label: "P95",
                    mean: "p95_latency_ms_mean",
                    std: "p95_latency_ms_std",
                    color: "#C6402C"
                }
            ]
        },
        {
            title: "Продолжительность прогона",
            unit: "Секунды",
            series: [
                {
                    label: "Время отправки",
                    mean: "send_duration_s_mean",
                    std: "send_duration_s_std",
                    color: "#202020"
                },
                {
                    label: "Общее время обработки",
                    mean: "duration_s_mean",
                    std: "duration_s_std",
                    color: "#C6402C"
                }
            ]
        }
    ];
    const grid = element(
        "div",
        "charts-grid"
    );
    definitions.forEach(definition => {
        const box = element(
            "section",
            "chart-panel"
        );
        box.append(
            element("h2", "", definition.title),
            element("p", "caption", definition.unit)
        );
        groupedBarChart(
            box,
            rows,
            definition.series
        );
        grid.append(box);
    });
    const notes = element(
        "section",
        "chart-panel"
    );
    notes.append(
        element("h2", "", "Условия эксперимента"),
        element(
            "p", "",
            "3 режима нагрузки × 3 прогона"
        ),
        element(
            "p", "",
            "1 000 событий в каждом прогоне"
        ),
        element(
            "p", "",
            "Интервал микробатча — 5 секунд"
        ),
        element(
            "p", "",
            "1 executor, 1 core, 1 GB RAM"
        ),
        element(
            "p", "",
            "Вертикальные интервалы показывают " +
            "± одно выборочное стандартное отклонение."
        )
    );
    grid.append(notes);
    root.append(grid);
}

/* ===== COMPUTATIONAL EXPERIMENT ===== */

function renderExperiment(data) {
    const s = data.summary;
    heading(
        "Вычислительный эксперимент",
        "Эксперимент № 01 · LOW / MEDIUM / HIGH"
    );
    kpis([
        ["Измерительных прогонов", number(s.runs)],
        ["Обработано событий", number(s.events)],
        [
            "Воспроизводимость",
            `${s.consistency_passed}/${s.consistency_total}`
        ],
        [
            "Контрольные проверки",
            `${s.control_passed}/${s.control_total}`
        ]
    ]);
    renderExperimentCharts(data);
    function statistic(row, metric) {
        return number(row[metric + "_mean"], 2) +
            " ± " +
            number(row[metric + "_std"], 2);
    }
    table(
        "Сводные показатели производительности",
        [
            "Режим",
            "Целевая нагрузка, событий/с",
            "Отправка, событий/с",
            "Throughput, событий/с",
            "Mean latency, мс",
            "P95, мс",
            "Время прогона, с"
        ],
        data.performance.map(row => [
            row.load_profile,
            number(row.target_rate),
            statistic(row, "send_rate"),
            statistic(row, "throughput"),
            statistic(row, "mean_latency_ms"),
            statistic(row, "p95_latency_ms"),
            statistic(row, "duration_s")
        ])
    );
    table(
        "Индивидуальные измерения",
        [
            "Режим",
            "Run ID",
            "События",
            "Throughput, событий/с",
            "Mean, мс",
            "P50, мс",
            "P95, мс",
            "Max, мс"
        ],
        data.measurements.map(row => [
            row.load_profile,
            row.run_id,
            number(row.event_count),
            number(row.throughput, 2),
            number(row.mean_latency_ms, 2),
            number(row.p50_latency_ms, 2),
            number(row.p95_latency_ms, 2),
            number(row.max_latency_ms, 2)
        ])
    );
    table(
        "Контроль корректности",
        ["Режим", "Run ID", "Проверки", "Результат"],
        data.control.map(row => [
            row.load_profile,
            row.run_id,
            Object.values(row.checks)
                .filter(Boolean).length +
                "/" +
                Object.keys(row.checks).length,
            row.passed ? "PASS" : "FAIL"
        ])
    );
    const notes = panel("Методика эксперимента");
    notes.append(
        element(
            "p", "",
            "Три измерительных прогона для каждого " +
            "режима нагрузки. Объём каждого прогона — " +
            "1000 событий с одинаковым бизнес-содержанием."
        ),
        element(
            "p", "",
            "Результаты представлены в формате " +
            "среднее значение ± выборочное " +
            "стандартное отклонение."
        ),
        element(
            "p", "",
            "Задержка измеряется до момента завершения материализации " +
            "очищенного микробатча Spark и не включает " +
            "полное время обновления интерфейса."
        )
    );
}

/* ===== PAGE INITIALIZATION ===== */

async function initialize() {
    const history = page === "/history";
    document.querySelectorAll(".nav a")
        .forEach(link => {
            if (link.getAttribute("href") === page) {
                link.setAttribute("aria-current", "page");
            }
        });
    try {
        const response = await fetch(
            history ? "/api/history" : "/api/experiment"
        );
        if (!response.ok) {
            throw new Error("HTTP " + response.status);
        }
        const data = await response.json();
        root.replaceChildren();
        if (history) {
            renderHistory(data);
        } else {
            renderExperiment(data);
        }
    } catch (error) {
        root.replaceChildren(
            element(
                "div",
                "error-state",
                "Ошибка загрузки данных: " + error.message
            )
        );
    }
}

initialize();
