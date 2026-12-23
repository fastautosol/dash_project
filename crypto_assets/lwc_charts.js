// 2026.12.23 — Unified TradingView Lightweight Charts v5.4 Renderer (Europe/Budapest TZ)
(() => {
    const chartRegistry = new Map();
    const TZ_BUDAPEST = "Europe/Budapest";
    const MAX_UNUSED_BAND_SERIES = 4;

    const fmtCrosshairTime = new Intl.DateTimeFormat("sv-SE", {
        timeZone: TZ_BUDAPEST,
        year: "numeric",
        month: "2-digit",
        day: "2-digit",
        hour: "2-digit",
        minute: "2-digit",
        hourCycle: "h23",
    });

    const fmtTickTime = new Intl.DateTimeFormat("en-GB", {
        timeZone: TZ_BUDAPEST,
        hour: "2-digit",
        minute: "2-digit",
        hourCycle: "h23",
    });

    const fmtTickDate = new Intl.DateTimeFormat("en-GB", {
        timeZone: TZ_BUDAPEST,
        day: "2-digit",
        month: "2-digit",
    });

    const fmtTickMonth = new Intl.DateTimeFormat("en-GB", {
        timeZone: TZ_BUDAPEST,
        month: "2-digit",
        year: "2-digit",
    });

    const fmtTickYear = new Intl.DateTimeFormat("en-GB", {
        timeZone: TZ_BUDAPEST,
        year: "numeric",
    });

    const BAND_COLORS = {
        bull: "rgba(34, 197, 94, 0.75)",
        bear: "rgba(239, 68, 68, 0.75)",
    };

    const BASE_LINE_OPTS = {
        lineWidth: 1,
        lastValueVisible: false,
        priceLineVisible: false,
        crosshairMarkerVisible: false,
        // Opcionális v5.4.0 Fritsch-Carlson görbítés (alapból egyenes marad):
        // lineType: window.LightweightCharts?.LineType?.Curved ?? 0,
    };

    function toBudapestDate(time) {
        if (typeof time === "number") return new Date(time * 1000);
        if (time && typeof time === "object" && "year" in time) {
            return new Date(Date.UTC(time.year, time.month - 1, time.day));
        }
        return new Date(time);
    }

    function isValidNum(val) {
        return val !== null && val !== undefined && val !== "" && Number.isFinite(Number(val));
    }

    function getPriceFormat(candles) {
        const last = candles && candles.length ? Number(candles[candles.length - 1].close) : 1;
        let precision = 2;
        if (last > 0 && last < 0.0001) precision = 8;
        else if (last > 0 && last < 0.01) precision = 6;
        else if (last > 0 && last < 1) precision = 5;
        else if (last > 0 && last < 100) precision = 4;
        return {
            type: "price",
            precision,
            minMove: Number((10 ** -precision).toFixed(precision)),
        };
    }

    function extractLinePoints(rows, key) {
        const out = [];
        for (const r of rows) {
            if (isValidNum(r[key])) {
                out.push({ time: r.time, value: Number(r[key]) });
            }
        }
        return out;
    }

    function extractBandSegments(rows) {
        const segments = [];
        let cur = null;

        for (const r of rows) {
            const hasBull = isValidNum(r.sha_band_bull);
            const hasBear = isValidNum(r.sha_band_bear);

            if (hasBull) {
                if (!cur || cur.side !== "bull") {
                    cur = { side: "bull", points: [] };
                    segments.push(cur);
                }
                cur.points.push({ time: r.time, value: Number(r.sha_band_bull) });
            } else if (hasBear) {
                if (!cur || cur.side !== "bear") {
                    cur = { side: "bear", points: [] };
                    segments.push(cur);
                }
                cur.points.push({ time: r.time, value: Number(r.sha_band_bear) });
            } else {
                cur = null;
            }
        }

        return segments.filter((s) => s.points.length >= 2);
    }

    function applyShaBands(state, indRows, showSha) {
        const LWC = window.LightweightCharts;
        const segments = showSha ? extractBandSegments(indRows) : [];

        for (let i = 0; i < segments.length; i++) {
            const seg = segments[i];
            const color = BAND_COLORS[seg.side];
            let entry = state.shaBandPool[i];

            if (!entry) {
                const series = state.chart.addSeries(LWC.LineSeries, {
                    ...BASE_LINE_OPTS,
                    color,
                    ...(state.priceFormat ? { priceFormat: state.priceFormat } : {}),
                });
                entry = { series, color };
                state.shaBandPool.push(entry);
            } else if (entry.color !== color) {
                entry.series.applyOptions({ color });
                entry.color = color;
            }

            entry.series.setData(seg.points);
        }

        const trimLimit = segments.length + MAX_UNUSED_BAND_SERIES;
        while (state.shaBandPool.length > trimLimit) {
            const removed = state.shaBandPool.pop();
            try {
                state.chart.removeSeries(removed.series);
            } catch (_) {}
        }

        for (let i = segments.length; i < state.shaBandPool.length; i++) {
            state.shaBandPool[i].series.setData([]);
        }
    }

    function applyPositionLines(state, levelObj) {
        if (!state || !state.candleSeries) return;

        for (const line of state.priceLines) {
            try {
                state.candleSeries.removePriceLine(line);
            } catch (_) {}
        }
        state.priceLines = [];

        if (!levelObj) return;

        const LineStyle = window.LightweightCharts?.LineStyle || { Solid: 0, Dotted: 1, Dashed: 2 };
        const entryPx = Number(levelObj.entry);
        const hasEntry = isValidNum(levelObj.entry) && entryPx > 0;
        const sideUpper = String(levelObj.side || "").toUpperCase();

        if (isValidNum(levelObj.tp) && Number(levelObj.tp) > 0) {
            state.priceLines.push(
                state.candleSeries.createPriceLine({
                    price: Number(levelObj.tp),
                    color: "#22c55e",
                    lineWidth: 1,
                    lineStyle: LineStyle.Dashed,
                    axisLabelVisible: true,
                    title: "TP",
                    hitTestTolerance: 3,
                })
            );
        }

        const slPx = Number(levelObj.sl);
        if (isValidNum(levelObj.sl) && slPx > 0) {
            const isLong = sideUpper === "LONG";
            const isShort = sideUpper === "SHORT";
            const isBe =
                hasEntry &&
                ((isLong && slPx >= entryPx * (1 - 1e-4)) ||
                 (isShort && slPx <= entryPx * (1 + 1e-4)));

            state.priceLines.push(
                state.candleSeries.createPriceLine({
                    price: slPx,
                    color: isBe ? "#38bdf8" : "#ef4444",
                    lineWidth: 1,
                    lineStyle: LineStyle.Dashed,
                    axisLabelVisible: true,
                    title: isBe ? "BE" : "SL",
                    axisLabelTextColor: isBe ? "#0b1220" : "#ffffff",
                    hitTestTolerance: 3,
                })
            );
        }

        if (hasEntry) {
            state.priceLines.push(
                state.candleSeries.createPriceLine({
                    price: entryPx,
                    color: "#38bdf8",
                    lineWidth: 1,
                    lineStyle: LineStyle.Dotted,
                    axisLabelVisible: true,
                    title: sideUpper || "ENTRY",
                    axisLabelTextColor: "#0b1220",
                    hitTestTolerance: 3,
                })
            );
        }
    }

    function destroyChart(regKey) {
        const old = chartRegistry.get(regKey);
        if (!old) return;
        try {
            old.resizeObserver?.disconnect();
            old.chart?.remove();
        } catch (_) {}
        chartRegistry.delete(regKey);
    }

    function createChartInstance(regKey, regPrefix, sym, container) {
        destroyChart(regKey);
        container.innerHTML = "";

        const LWC = window.LightweightCharts;
        const chart = LWC.createChart(container, {
            width: container.clientWidth || 320,
            height: container.clientHeight || 170,
            layout: {
                background: { color: "#111317" },
                textColor: "#9ca3af",
                fontSize: 11,
                fontFamily: "monospace",
            },
            localization: {
                locale: "hu-HU",
                timeFormatter: (time) => fmtCrosshairTime.format(toBudapestDate(time)),
            },
            grid: {
                vertLines: { color: "#1c2028" },
                horzLines: { color: "#1c2028" },
            },
            rightPriceScale: {
                borderColor: "#23272f",
                scaleMargins: { top: 0.12, bottom: 0.12 },
            },
            timeScale: {
                borderColor: "#23272f",
                timeVisible: true,
                secondsVisible: false,
                barSpacing: 3,
                minBarSpacing: 1,
                rightOffset: 2,
                tickMarkFormatter: (time, tickMarkType) => {
                    const d = toBudapestDate(time);
                    if (tickMarkType === 0) return fmtTickYear.format(d);
                    if (tickMarkType === 1) return fmtTickMonth.format(d);
                    if (tickMarkType === 2) return fmtTickDate.format(d);
                    return fmtTickTime.format(d);
                },
            },
            crosshair: { mode: 1 },
        });

        const shaSeries = chart.addSeries(LWC.CandlestickSeries, {
            upColor: "orange",
            downColor: "purple",
            borderUpColor: "orange",
            borderDownColor: "purple",
            wickUpColor: "orange",
            wickDownColor: "purple",
            lastValueVisible: false,
            priceLineVisible: false,
        });

        const candleSeries = chart.addSeries(LWC.CandlestickSeries, {
            upColor: "#198754",
            downColor: "#dc3545",
            borderUpColor: "#198754",
            borderDownColor: "#dc3545",
            wickUpColor: "#198754",
            wickDownColor: "#dc3545",
        });

        const seriesMap = {
            ema50: chart.addSeries(LWC.LineSeries, { ...BASE_LINE_OPTS, color: "#f59e0b" }),
            sma50: chart.addSeries(LWC.LineSeries, { ...BASE_LINE_OPTS, color: "#3b82f6" }),
            vwap: chart.addSeries(LWC.LineSeries, { ...BASE_LINE_OPTS, color: "#a855f7", lineWidth: 2 }),
            bb_upper: chart.addSeries(LWC.LineSeries, { ...BASE_LINE_OPTS, color: "rgba(56, 189, 248, 0.55)" }),
            bb_middle: chart.addSeries(LWC.LineSeries, { ...BASE_LINE_OPTS, color: "rgba(56, 189, 248, 0.30)" }),
            bb_lower: chart.addSeries(LWC.LineSeries, { ...BASE_LINE_OPTS, color: "rgba(56, 189, 248, 0.55)" }),
            dc_upper: chart.addSeries(LWC.LineSeries, { ...BASE_LINE_OPTS, color: "rgba(244, 114, 182, 0.55)" }),
            dc_middle: chart.addSeries(LWC.LineSeries, { ...BASE_LINE_OPTS, color: "rgba(244, 114, 182, 0.30)" }),
            dc_lower: chart.addSeries(LWC.LineSeries, { ...BASE_LINE_OPTS, color: "rgba(244, 114, 182, 0.55)" }),
        };

        const resizeObserver = new ResizeObserver((entries) => {
            for (const entry of entries) {
                const { width, height } = entry.contentRect;
                if (width > 0 && height > 0) {
                    chart.applyOptions({ width: Math.floor(width), height: Math.floor(height) });
                }
            }
        });
        resizeObserver.observe(container);

        const state = {
            prefix: regPrefix,
            sym,
            container,
            chart,
            candleSeries,
            shaSeries,
            seriesMap,
            shaBandPool: [],
            priceLines: [],
            resizeObserver,
            initializedFit: false,
            lastPrecision: null,
            priceFormat: null,
        };
        chartRegistry.set(regKey, state);
        return state;
    }

    function applyPriceFormatIfChanged(state, priceFormat) {
        if (state.lastPrecision === priceFormat.precision) return;
        state.candleSeries.applyOptions({ priceFormat });
        state.shaSeries.applyOptions({ priceFormat });
        for (const series of Object.values(state.seriesMap)) {
            series.applyOptions({ priceFormat });
        }
        for (const entry of state.shaBandPool) {
            entry.series.applyOptions({ priceFormat });
        }
        state.lastPrecision = priceFormat.precision;
        state.priceFormat = priceFormat;
    }

    function renderCharts(domPrefix, regPrefix, payload, indicators, levels) {
        if (!window.LightweightCharts || !payload || !payload.charts) {
            return window.dash_clientside?.no_update;
        }

        const chartsData = payload.charts;
        const activeIndicators = new Set(indicators || []);
        const levelMap = levels || {};

        for (const [key, state] of chartRegistry.entries()) {
            if (
                !state.container?.isConnected ||
                (state.prefix === regPrefix && !Object.hasOwn(chartsData, state.sym))
            ) {
                destroyChart(key);
            }
        }

        for (const [sym, data] of Object.entries(chartsData)) {
            const safeSym = sym.replaceAll("/", "-");
            const domId = domPrefix ? `chart-${domPrefix}-${safeSym}` : `chart-${safeSym}`;
            const container = document.getElementById(domId);
            if (!container) continue;

            const regKey = `${regPrefix}:${sym}`;
            let state = chartRegistry.get(regKey);
            if (!state || state.container !== container) {
                state = createChartInstance(regKey, regPrefix, sym, container);
            }

            const candles = data.candles || [];
            const indRows = data.indicators || [];
            applyPriceFormatIfChanged(state, getPriceFormat(candles));

            state.candleSeries.setData(candles);

            const showSha = activeIndicators.has("sha50");
            state.shaSeries.setData(showSha ? (data.sha50 || []) : []);
            applyShaBands(state, indRows, showSha);

            state.seriesMap.ema50.setData(activeIndicators.has("ema50") ? extractLinePoints(indRows, "ema50") : []);
            state.seriesMap.sma50.setData(activeIndicators.has("sma50") ? extractLinePoints(indRows, "sma50") : []);
            state.seriesMap.vwap.setData(activeIndicators.has("vwap") ? extractLinePoints(indRows, "vwap") : []);

            const showBB = activeIndicators.has("bb50");
            state.seriesMap.bb_upper.setData(showBB ? extractLinePoints(indRows, "bb_upper") : []);
            state.seriesMap.bb_middle.setData(showBB ? extractLinePoints(indRows, "bb_middle") : []);
            state.seriesMap.bb_lower.setData(showBB ? extractLinePoints(indRows, "bb_lower") : []);

            const showDC = activeIndicators.has("dc50");
            state.seriesMap.dc_upper.setData(showDC ? extractLinePoints(indRows, "dc_upper") : []);
            state.seriesMap.dc_middle.setData(showDC ? extractLinePoints(indRows, "dc_middle") : []);
            state.seriesMap.dc_lower.setData(showDC ? extractLinePoints(indRows, "dc_lower") : []);

            applyPositionLines(state, levelMap[sym]);

            if (!state.initializedFit && candles.length > 0) {
                state.chart.timeScale().scrollToRealTime();
                state.initializedFit = true;
            }
        }

        return Date.now();
    }

    window.Crypto_Charts = (prefix, payload, indicators, levels = {}) =>
        renderCharts(prefix, prefix || "default", payload, indicators, levels);

    window.Bybit_Charts = (payload, indicators, levels = {}) =>
        renderCharts("", "bybit-legacy", payload, indicators, levels);
    window.MEXC_Charts = (payload, indicators, levels = {}) =>
        renderCharts("", "mexc-legacy", payload, indicators, levels);
})();
