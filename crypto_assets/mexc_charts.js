// 2026.12.07  18.00 — TradingView Lightweight Charts  (Europe/Budapest TZ)
(() => {
    const chartRegistry = new Map();
    const TZ = "Europe/Budapest";

    const fmtCrosshair = new Intl.DateTimeFormat("en-GB", {
        timeZone: TZ,
        day: "2-digit",
        month: "short",
        year: "2-digit",
        hour: "2-digit",
        minute: "2-digit",
        hourCycle: "h23",
    });

    const fmtTime = new Intl.DateTimeFormat("en-GB", {
        timeZone: TZ,
        hour: "2-digit",
        minute: "2-digit",
        hourCycle: "h23",
    });

    const fmtDay = new Intl.DateTimeFormat("en-GB", {
        timeZone: TZ,
        day: "2-digit",
        month: "short",
    });

    const fmtMonth = new Intl.DateTimeFormat("en-GB", {
        timeZone: TZ,
        month: "short",
        year: "2-digit",
    });

    const fmtYear = new Intl.DateTimeFormat("en-GB", {
        timeZone: TZ,
        year: "numeric",
    });

    const addCandles = (chart, opts) =>
        typeof chart.addCandlestickSeries === "function"
            ? chart.addCandlestickSeries(opts)
            : chart.addSeries(window.LightweightCharts.CandlestickSeries, opts);

    const addLine = (chart, opts) =>
        typeof chart.addLineSeries === "function"
            ? chart.addLineSeries(opts)
            : chart.addSeries(window.LightweightCharts.LineSeries, opts);

    function getPriceFormat(candles) {
        const last = candles && candles.length ? Number(candles[candles.length - 1].close) : 1;
        let precision = 2;
        if (last > 0 && last < 0.01) precision = 6;
        else if (last < 1) precision = 5;
        else if (last < 100) precision = 4;
        return {
            type: "price",
            precision,
            minMove: Number((10 ** -precision).toFixed(precision)),
        };
    }

    function extractLinePoints(rows, key) {
        const out = [];
        for (const r of rows) {
            const v = r[key];
            if (v !== null && v !== undefined && !Number.isNaN(Number(v))) {
                out.push({ time: r.time, value: Number(v) });
            }
        }
        return out;
    }

    function applyPositionLines(state, levelObj) {
        if (!state || !state.candleSeries) return;

        if (Array.isArray(state.priceLines)) {
            for (const line of state.priceLines) {
                try {
                    state.candleSeries.removePriceLine(line);
                } catch (_) {}
            }
        }
        state.priceLines = [];

        if (!levelObj) return;

        const LineStyle = window.LightweightCharts?.LineStyle || { Solid: 0, Dotted: 1, Dashed: 2 };

        if (levelObj.tp && Number(levelObj.tp) > 0) {
            state.priceLines.push(
                state.candleSeries.createPriceLine({
                    price: Number(levelObj.tp),
                    color: "#22c55e",
                    lineWidth: 1,
                    lineStyle: LineStyle.Dashed,
                    axisLabelVisible: true,
                    title: "TP",
                })
            );
        }

        if (levelObj.sl && Number(levelObj.sl) > 0) {
            state.priceLines.push(
                state.candleSeries.createPriceLine({
                    price: Number(levelObj.sl),
                    color: "#ef4444",
                    lineWidth: 1,
                    lineStyle: LineStyle.Dashed,
                    axisLabelVisible: true,
                    title: "SL",
                })
            );
        }

        if (levelObj.entry && Number(levelObj.entry) > 0) {
            state.priceLines.push(
                state.candleSeries.createPriceLine({
                    price: Number(levelObj.entry),
                    color: "#38bdf8",
                    lineWidth: 1,
                    lineStyle: LineStyle.Dotted,
                    axisLabelVisible: true,
                    title: (levelObj.side || "ENTRY").toUpperCase(),
                })
            );
        }
    }

    function destroyChart(sym) {
        const old = chartRegistry.get(sym);
        if (!old) return;
        try {
            old.resizeObserver?.disconnect();
            old.chart?.remove();
        } catch (_) {}
        chartRegistry.delete(sym);
    }

    function createChartInstance(sym, container) {
        destroyChart(sym);
        container.innerHTML = "";

        const chart = window.LightweightCharts.createChart(container, {
            width: container.clientWidth || 320,
            height: container.clientHeight || 210,
            layout: {
                background: { color: "#111317" },
                textColor: "#9ca3af",
                fontSize: 11,
                fontFamily: "monospace",
            },
            localization: {
                timeFormatter: (unixSec) =>
                    fmtCrosshair.format(new Date(Number(unixSec) * 1000)).replace(",", ""),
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
                barSpacing: 4,      // Vastagabb gyertyák (6 felett szélesít, pl. 8–10 ideális)
                minBarSpacing: 1,   // Kicsinyítésnél sem engedi ennél sűrűbbre
                rightOffset: 3,     // 4 gyertyányi hely a jobb szélen, hogy ne takarja ki a skála
                tickMarkFormatter: (unixSec, tickMarkType) => {
                    const d = new Date(Number(unixSec) * 1000);
                    if (tickMarkType === 0) return fmtYear.format(d);
                    if (tickMarkType === 1) return fmtMonth.format(d);
                    if (tickMarkType === 2) return fmtDay.format(d);
                    return fmtTime.format(d);
                },
            },
            crosshair: {
                mode: 1,
            },
        });

        const shaSeries = addCandles(chart, {
            upColor: "rgba(34, 197, 94, 0.35)",
            downColor: "rgba(239, 68, 68, 0.35)",
            borderUpColor: "rgba(34, 197, 94, 0.5)",
            borderDownColor: "rgba(239, 68, 68, 0.5)",
            wickUpColor: "rgba(34, 197, 94, 0.5)",
            wickDownColor: "rgba(239, 68, 68, 0.5)",
            lastValueVisible: false,
            priceLineVisible: false,
        });

        const candleSeries = addCandles(chart, {
            upColor: "#198754",
            downColor: "#dc3545",
            borderUpColor: "#198754",
            borderDownColor: "#dc3545",
            wickUpColor: "#198754",
            wickDownColor: "#dc3545",
        });

        const baseLineOpts = {
            lineWidth: 1,
            lastValueVisible: false,
            priceLineVisible: false,
            crosshairMarkerVisible: false,
        };

        const seriesMap = {
            ema50: addLine(chart, { ...baseLineOpts, color: "#f59e0b" }),
            sma50: addLine(chart, { ...baseLineOpts, color: "#3b82f6" }),
            vwap: addLine(chart, { ...baseLineOpts, color: "#a855f7", lineWidth: 2 }),
            bb_upper: addLine(chart, { ...baseLineOpts, color: "rgba(56, 189, 248, 0.55)" }),
            bb_middle: addLine(chart, { ...baseLineOpts, color: "rgba(56, 189, 248, 0.30)" }),
            bb_lower: addLine(chart, { ...baseLineOpts, color: "rgba(56, 189, 248, 0.55)" }),
            dc_upper: addLine(chart, { ...baseLineOpts, color: "rgba(244, 114, 182, 0.55)" }),
            dc_middle: addLine(chart, { ...baseLineOpts, color: "rgba(244, 114, 182, 0.30)" }),
            dc_lower: addLine(chart, { ...baseLineOpts, color: "rgba(244, 114, 182, 0.55)" }),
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
            container,
            chart,
            candleSeries,
            shaSeries,   
            seriesMap,
            priceLines: [],
            resizeObserver,
            initializedFit: false,
        };
        chartRegistry.set(sym, state);
        return state;
    }

    window.MEXC_Charts = function (payload, indicators, levels = {}) {
        if (!window.LightweightCharts || !payload || !payload.charts) {
            return window.dash_clientside.no_update;
        }

        const chartsData = payload.charts;
        const activeIndicators = new Set(indicators || []);

        // Rácsból kikerült szimbólumok takarítása
        for (const sym of Array.from(chartRegistry.keys())) {
            if (!chartsData[sym]) {
                destroyChart(sym);
            }
        }

        for (const [sym, data] of Object.entries(chartsData)) {
            const domId = "chart-" + sym.replaceAll("/", "-");
            const container = document.getElementById(domId);
            if (!container) continue;

            let state = chartRegistry.get(sym);
            if (!state || state.container !== container) {
                state = createChartInstance(sym, container);
            }

            const candles = data.candles || [];
            const indRows = data.indicators || [];

            state.candleSeries.applyOptions({ priceFormat: getPriceFormat(candles) });
            state.candleSeries.setData(candles);
            
            const showSha = activeIndicators.has("sha50");
            state.shaSeries.applyOptions({ priceFormat: getPriceFormat(candles) });
            state.shaSeries.setData(showSha ? (data.sha50 || []) : []);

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

            applyPositionLines(state, levels[sym]);

            if (!state.initializedFit && candles.length > 0) {
                state.chart.timeScale().scrollToRealTime();
                state.initializedFit = true;
            }
        }

        return Date.now();
    };
})();
