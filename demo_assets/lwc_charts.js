// 2026.11.30 — TradingView Lightweight Charts v5 Multi-Grid & Focus Modal Renderer

window.renderSingleLWChart = function (containerEl, chartData, selectedIndicators, options) {
    const candles = (chartData && chartData.candles) || [];
    const indicators = (chartData && chartData.indicators) || [];
    if (!containerEl || !Array.isArray(candles) || candles.length === 0) {
        return null;
    }

    containerEl.innerHTML = "";

    const isModal = Boolean(options && options.isModal);
    const subPaneHeight = isModal ? 85 : 52;

    const chart = LightweightCharts.createChart(containerEl, {
        autoSize: true,
        layout: {
            background: { color: "#111317" },
            textColor: "#D1D4DC",
            fontSize: isModal ? 12 : 10,
        },
        grid: {
            vertLines: { color: "#1c2028" },
            horzLines: { color: "#1c2028" },
        },
        crosshair: { mode: 1 },
        rightPriceScale: {
            borderColor: "#2b313c",
            minimumWidth: isModal ? 68 : 54,
        },
        timeScale: {
            barSpacing: isModal ? 5.5 : 2.8,
            rightOffset: 3,
            borderColor: "#2b313c",
            timeVisible: true,
            secondsVisible: false,
        },
    });

    // 1. Gyertyák (Main Pane 0)
    const candleSeries = chart.addSeries(LightweightCharts.CandlestickSeries, {
        upColor: "#26a69a",
        downColor: "#ef5350",
        borderVisible: false,
        wickUpColor: "#26a69a",
        wickDownColor: "#ef5350",
    });
    candleSeries.setData(
        candles.map((c) => ({
            time: c.time,
            open: c.open,
            high: c.high,
            low: c.low,
            close: c.close,
        }))
    );

    // 2. Overlay Indikátorok
    if (selectedIndicators.includes("sma50")) {
        const s = chart.addSeries(LightweightCharts.LineSeries, {
            color: "#42a5f5",
            lineWidth: 1,
            priceLineVisible: false,
            lastValueVisible: false,
        });
        s.setData(indicators.filter((x) => x.sma50 != null).map((x) => ({ time: x.time, value: x.sma50 })));
    }

    if (selectedIndicators.includes("ema50")) {
        const s = chart.addSeries(LightweightCharts.LineSeries, {
            color: "#f5a623",
            lineWidth: 1.5,
            priceLineVisible: false,
            lastValueVisible: false,
        });
        s.setData(indicators.filter((x) => x.ema50 != null).map((x) => ({ time: x.time, value: x.ema50 })));
    }

    if (selectedIndicators.includes("bb50")) {
        const upper = chart.addSeries(LightweightCharts.LineSeries, {
            color: "#29b6f6",
            lineWidth: 1,
            priceLineVisible: false,
            lastValueVisible: false,
        });
        const mid = chart.addSeries(LightweightCharts.LineSeries, {
            color: "#78909c",
            lineWidth: 1,
            lineStyle: 2,
            priceLineVisible: false,
            lastValueVisible: false,
        });
        const lower = chart.addSeries(LightweightCharts.LineSeries, {
            color: "#29b6f6",
            lineWidth: 1,
            priceLineVisible: false,
            lastValueVisible: false,
        });
        upper.setData(indicators.filter((x) => x.bb_upper != null).map((x) => ({ time: x.time, value: x.bb_upper })));
        mid.setData(indicators.filter((x) => x.bb_middle != null).map((x) => ({ time: x.time, value: x.bb_middle })));
        lower.setData(indicators.filter((x) => x.bb_lower != null).map((x) => ({ time: x.time, value: x.bb_lower })));
    }

    if (selectedIndicators.includes("dc50")) {
        const upper = chart.addSeries(LightweightCharts.LineSeries, {
            color: "#ab47bc",
            lineWidth: 1,
            priceLineVisible: false,
            lastValueVisible: false,
        });
        const mid = chart.addSeries(LightweightCharts.LineSeries, {
            color: "#78909c",
            lineWidth: 1,
            lineStyle: 2,
            priceLineVisible: false,
            lastValueVisible: false,
        });
        const lower = chart.addSeries(LightweightCharts.LineSeries, {
            color: "#ab47bc",
            lineWidth: 1,
            priceLineVisible: false,
            lastValueVisible: false,
        });
        upper.setData(indicators.filter((x) => x.dc_upper != null).map((x) => ({ time: x.time, value: x.dc_upper })));
        mid.setData(indicators.filter((x) => x.dc_middle != null).map((x) => ({ time: x.time, value: x.dc_middle })));
        lower.setData(indicators.filter((x) => x.dc_lower != null).map((x) => ({ time: x.time, value: x.dc_lower })));
    }

    if (selectedIndicators.includes("vwap")) {
        const s = chart.addSeries(LightweightCharts.LineSeries, {
            color: "#00e676",
            lineWidth: 1.5,
            priceLineVisible: false,
            lastValueVisible: false,
        });
        s.setData(indicators.filter((x) => x.vwap != null).map((x) => ({ time: x.time, value: x.vwap })));
    }

    if (selectedIndicators.includes("gann_hilo")) {
        const gannValid = indicators.filter((x) => x.gann_hilo != null);

        const gannBull = chart.addSeries(LightweightCharts.LineSeries, {
            color: "#26a69a",
            lineWidth: 2,
            priceLineVisible: false,
            lastValueVisible: false,
            crosshairMarkerVisible: false,
        });

        const gannBear = chart.addSeries(LightweightCharts.LineSeries, {
            color: "#ef5350",
            lineWidth: 2,
            priceLineVisible: false,
            lastValueVisible: false,
            crosshairMarkerVisible: false,
        });

        gannBull.setData(
            gannValid.map((x) => (x.gann_dir === 1 ? { time: x.time, value: x.gann_hilo } : { time: x.time }))
        );
        gannBear.setData(
            gannValid.map((x) => (x.gann_dir === -1 ? { time: x.time, value: x.gann_hilo } : { time: x.time }))
        );
    }

    // 3. Dinamikus Sub-Pane kezelés (Volume Delta / RSI 14 / Open Interest)
    let nextPaneIndex = 1;

    if (selectedIndicators.includes("volume_delta")) {
        const paneIdx = nextPaneIndex++;
        chart.addPane({ height: subPaneHeight });

        const buyVol = chart.addSeries(
            LightweightCharts.HistogramSeries,
            {
                color: "#26a69a",
                priceFormat: { type: "volume" },
                priceLineVisible: false,
                lastValueVisible: false,
                baseLineVisible: false,
            },
            paneIdx
        );

        const sellVol = chart.addSeries(
            LightweightCharts.HistogramSeries,
            {
                color: "#ef5350",
                priceFormat: { type: "volume" },
                priceLineVisible: false,
                lastValueVisible: false,
                baseLineVisible: false,
            },
            paneIdx
        );

        buyVol.setData(
            indicators.filter((x) => x.buy_vol != null && x.buy_vol > 0).map((x) => ({ time: x.time, value: x.buy_vol }))
        );
        sellVol.setData(
            indicators.filter((x) => x.sell_vol != null && x.sell_vol > 0).map((x) => ({ time: x.time, value: -x.sell_vol }))
        );
    }

    if (selectedIndicators.includes("rsi14")) {
        const rsiData = indicators.filter((x) => x.rsi14 != null).map((x) => ({ time: x.time, value: x.rsi14 }));
        if (rsiData.length > 0) {
            const paneIdx = nextPaneIndex++;
            chart.addPane({ height: subPaneHeight });

            const rsiSeries = chart.addSeries(
                LightweightCharts.LineSeries,
                {
                    color: "#ba68c8",
                    lineWidth: 1.5,
                    priceLineVisible: false,
                    lastValueVisible: true,
                },
                paneIdx
            );
            rsiSeries.setData(rsiData);

            // 70 / 30 küszöbvonalak
            rsiSeries.createPriceLine({
                price: 70,
                color: "rgba(239, 83, 80, 0.45)",
                lineWidth: 1,
                lineStyle: 2,
                axisLabelVisible: false,
            });
            rsiSeries.createPriceLine({
                price: 30,
                color: "rgba(38, 166, 154, 0.45)",
                lineWidth: 1,
                lineStyle: 2,
                axisLabelVisible: false,
            });
        }
    }

    if (selectedIndicators.includes("oi")) {
        const oiData = indicators.filter((x) => x.oi != null && x.oi > 0).map((x) => ({ time: x.time, value: x.oi }));
        if (oiData.length > 0) {
            const paneIdx = nextPaneIndex++;
            chart.addPane({ height: subPaneHeight });

            const oiSeries = chart.addSeries(
                LightweightCharts.AreaSeries,
                {
                    lineColor: "#26c6da",
                    topColor: "rgba(38, 198, 218, 0.28)",
                    bottomColor: "rgba(38, 198, 218, 0.02)",
                    lineWidth: 1.5,
                    priceFormat: { type: "volume" },
                    priceLineVisible: false,
                    lastValueVisible: true,
                },
                paneIdx
            );
            oiSeries.setData(oiData);
        }
    }

    return chart;
};

window.LWCharts = function (payload, selectedIndicators) {
    if (typeof LightweightCharts === "undefined") {
        console.error("LightweightCharts library not loaded");
        return "LWCharts missing";
    }

    if (!payload || !payload.charts) {
        return "No data";
    }

    const chartsMap = payload.charts;
    const modalSymbol = payload.modalSymbol || null;
    const activeInds = selectedIndicators || [];

    if (!window.lwcCharts) {
        window.lwcCharts = {};
    }

    // requestAnimationFrame biztosítja, hogy a dinamikus Dash kártyák DOM-elemei már létezzenek
    requestAnimationFrame(() => {
        // 1. Régi chart példányok takarítása (memóriaszivárgás ellen)
        Object.keys(window.lwcCharts).forEach((key) => {
            if (window.lwcCharts[key]) {
                try {
                    window.lwcCharts[key].remove();
                } catch (e) {}
                delete window.lwcCharts[key];
            }
        });

        // 2. Grid kártyák renderelése
        Object.keys(chartsMap).forEach((symbol) => {
            const safeId = symbol.replace("/", "-");
            const el = document.getElementById(`chart-${safeId}`);
            if (!el) return;

            try {
                const instance = window.renderSingleLWChart(el, chartsMap[symbol], activeInds, { isModal: false });
                if (instance) {
                    window.lwcCharts[safeId] = instance;
                }
            } catch (err) {
                console.error("Chart render failed:", symbol, err);
            }
        });

        // 3. Fókusz Modal chart renderelése (ha nyitva van)
        if (modalSymbol && chartsMap[modalSymbol]) {
            const modalEl = document.getElementById("modal-chart-container");
            if (modalEl) {
                try {
                    const modalInstance = window.renderSingleLWChart(modalEl, chartsMap[modalSymbol], activeInds, { isModal: true });
                    if (modalInstance) {
                        window.lwcCharts["__modal__"] = modalInstance;
                    }
                } catch (err) {
                    console.error("Modal chart render failed:", modalSymbol, err);
                }
            }
        }
    });

    return "rendered";
};
