// 2026.12.03 v2 — TradingView Lightweight Charts v5 Multi-Grid & Focus Modal Renderer

(function () {
    "use strict";

    const TZ = "Europe/Budapest";
    const MODAL_KEY = "__modal__";

    const timeFmt = new Intl.DateTimeFormat("hu-HU", { timeZone: TZ, hour: "2-digit", minute: "2-digit", hourCycle: "h23" });
    const dateFmt = new Intl.DateTimeFormat("hu-HU", { timeZone: TZ, month: "2-digit", day: "2-digit" });
    const fullFmt = new Intl.DateTimeFormat("hu-HU", {
        timeZone: TZ, year: "numeric", month: "2-digit", day: "2-digit",
        hour: "2-digit", minute: "2-digit", hourCycle: "h23",
    });
    const toDate = (t) => new Date((typeof t === "number" ? t : 0) * 1000);

    // key -> { chart, el, indKey, isModal, series: [{ api, map, last }], symbol? }
    const registry = {};

    // ---------- Series segédek ----------
    const pick = (key) => (_c, ind) =>
        ind.filter((x) => x[key] != null).map((x) => ({ time: x.time, value: x[key] }));

    function addSeries(entry, type, opts, map, pane) {
        const api = entry.chart.addSeries(type, opts, pane || 0);
        const s = { api, map, last: null };
        entry.series.push(s);
        return s;
    }

    function addLine(entry, color, map, extra) {
        return addSeries(
            entry,
            LightweightCharts.LineSeries,
            Object.assign(
                { color, lineWidth: 1, priceLineVisible: false, lastValueVisible: false },
                extra || {}
            ),
            map
        );
    }

    function setPaneHeight(entry, paneIdx, h) {
        try {
            const panes = entry.chart.panes();
            if (panes[paneIdx]) panes[paneIdx].setHeight(h);
        } catch (e) { /* régebbi build: nincs pane API */ }
    }

    // Új adat szinkronja: első alkalommal setData, utána csak az újabb/utolsó gyertyák update()-je.
    function sync(s, data) {
        if (!data || data.length === 0) return;
        const lastNew = data[data.length - 1].time;
        if (s.last == null || lastNew < s.last) {
            s.api.setData(data);
        } else {
            for (let i = 0; i < data.length; i++) {
                if (data[i].time >= s.last) s.api.update(data[i]);
            }
        }
        s.last = lastNew;
    }

    // ---------- Chart építés ----------
    function createEntry(el, isModal, inds) {
        el.innerHTML = "";
        const subPaneHeight = isModal ? 85 : 52;

        const chart = LightweightCharts.createChart(el, {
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
            localization: {
                timeFormatter: (t) => fullFmt.format(toDate(t)),
            },
            timeScale: {
                barSpacing: isModal ? 5.5 : 2.8,
                rightOffset: 3,
                borderColor: "#2b313c",
                timeVisible: true,
                secondsVisible: false,
                tickMarkFormatter: (time) => {
                    const d = toDate(time);
                    const t = timeFmt.format(d);
                    return t === "00:00" ? dateFmt.format(d) : t;
                },
            },
        });

        const entry = { chart, el, indKey: inds.join(","), isModal, series: [] };
        const has = (k) => inds.includes(k);

        // 1. Gyertyák (Pane 0)
        addSeries(
            entry,
            LightweightCharts.CandlestickSeries,
            {
                upColor: "#26a69a",
                downColor: "#ef5350",
                borderVisible: false,
                wickUpColor: "#26a69a",
                wickDownColor: "#ef5350",
            },
            (c) => c.map((x) => ({ time: x.time, open: x.open, high: x.high, low: x.low, close: x.close }))
        );

        // 2. Overlay indikátorok
        if (has("sma50")) addLine(entry, "#42a5f5", pick("sma50"));
        if (has("ema50")) addLine(entry, "#f5a623", pick("ema50"), { lineWidth: 2 });

        if (has("bb50")) {
            addLine(entry, "#29b6f6", pick("bb_upper"));
            addLine(entry, "#78909c", pick("bb_middle"), { lineStyle: 2 });
            addLine(entry, "#29b6f6", pick("bb_lower"));
        }

        if (has("dc50")) {
            addLine(entry, "#ab47bc", pick("dc_upper"));
            addLine(entry, "#78909c", pick("dc_middle"), { lineStyle: 2 });
            addLine(entry, "#ab47bc", pick("dc_lower"));
        }

        if (has("vwap")) addLine(entry, "#00e676", pick("vwap"), { lineWidth: 2 });

        if (has("gann_hilo")) {
            const gann = (dir) => (_c, ind) =>
                ind
                    .filter((x) => x.gann_hilo != null)
                    .map((x) => (x.gann_dir === dir ? { time: x.time, value: x.gann_hilo } : { time: x.time }));
            addLine(entry, "#26a69a", gann(1), { lineWidth: 2, crosshairMarkerVisible: false });
            addLine(entry, "#ef5350", gann(-1), { lineWidth: 2, crosshairMarkerVisible: false });
        }

        // 3. Sub-pane-ek (Volume Delta / RSI 14 / Open Interest)
        let nextPane = 1;

        if (has("volume_delta")) {
            const p = nextPane++;
            const base = { priceFormat: { type: "volume" }, priceLineVisible: false, lastValueVisible: false, baseLineVisible: false };
            addSeries(
                entry, LightweightCharts.HistogramSeries, Object.assign({ color: "#26a69a" }, base),
                (_c, ind) => ind.filter((x) => x.buy_vol != null && x.buy_vol > 0).map((x) => ({ time: x.time, value: x.buy_vol })),
                p
            );
            addSeries(
                entry, LightweightCharts.HistogramSeries, Object.assign({ color: "#ef5350" }, base),
                (_c, ind) => ind.filter((x) => x.sell_vol != null && x.sell_vol > 0).map((x) => ({ time: x.time, value: -x.sell_vol })),
                p
            );
            setPaneHeight(entry, p, subPaneHeight);
        }

        return { entry, subPaneHeight, has, nextPane };
    }

    // Az adatfüggő sub-pane-ek (RSI, OI) csak akkor jönnek létre, ha az első adatban van érték.
    function addDataDependentPanes(ctx, data) {
        const { entry, subPaneHeight, has } = ctx;
        let p = ctx.nextPane;
        const inds = data.indicators || [];

        if (has("rsi14") && inds.some((x) => x.rsi14 != null)) {
            const s = addSeries(
                entry, LightweightCharts.LineSeries,
                { color: "#ba68c8", lineWidth: 1, priceLineVisible: false, lastValueVisible: true },
                pick("rsi14"), p
            );
            s.api.createPriceLine({ price: 70, color: "rgba(239, 83, 80, 0.45)", lineWidth: 1, lineStyle: 2, axisLabelVisible: false });
            s.api.createPriceLine({ price: 30, color: "rgba(38, 166, 154, 0.45)", lineWidth: 1, lineStyle: 2, axisLabelVisible: false });
            setPaneHeight(entry, p, subPaneHeight);
            p++;
        }

        if (has("oi") && inds.some((x) => x.oi != null && x.oi > 0)) {
            addSeries(
                entry, LightweightCharts.AreaSeries,
                {
                    lineColor: "#26c6da",
                    topColor: "rgba(38, 198, 218, 0.28)",
                    bottomColor: "rgba(38, 198, 218, 0.02)",
                    lineWidth: 2,
                    priceFormat: { type: "volume" },
                    priceLineVisible: false,
                    lastValueVisible: true,
                },
                (_c, ind) => ind.filter((x) => x.oi != null && x.oi > 0).map((x) => ({ time: x.time, value: x.oi })),
                p
            );
            setPaneHeight(entry, p, subPaneHeight);
        }
    }

    function updateEntry(entry, data) {
        const candles = (data && data.candles) || [];
        const inds = (data && data.indicators) || [];
        entry.series.forEach((s) => sync(s, s.map(candles, inds)));
    }

    function dispose(key) {
        const entry = registry[key];
        if (!entry) return;
        try { entry.chart.remove(); } catch (e) { /* már eltávolítva */ }
        delete registry[key];
    }

    // Létező chart frissítése, vagy (új DOM elem / változott indikátor-készlet esetén) újraépítése.
    function upsert(key, el, data, inds, isModal) {
        const indKey = inds.join(",");
        const existing = registry[key];

        if (existing && existing.el === el && el.isConnected && existing.indKey === indKey) {
            updateEntry(existing, data);
            return;
        }

        dispose(key);
        if (!data || !data.candles || data.candles.length === 0) return;

        const built = createEntry(el, isModal, inds);
        addDataDependentPanes(built, data);
        updateEntry(built.entry, data);
        registry[key] = built.entry;
    }

    // ---------- Rács ----------
    function renderGrid(payload, inds, attempt) {
        const charts = payload.charts || {};

        Object.keys(registry).forEach((k) => {
            if (k !== MODAL_KEY && !(k in charts)) dispose(k);
        });

        let missing = 0;
        Object.keys(charts).forEach((symbol) => {
            const el = document.getElementById("chart-" + symbol.replace("/", "-"));
            if (!el) { missing++; return; }
            try {
                upsert(symbol, el, charts[symbol], inds, false);
            } catch (err) {
                console.error("Chart render failed:", symbol, err);
            }
        });

        // A Dash kártyák DOM-ja lehet, hogy még nem állt fel: rövid újrapróbálkozás.
        if (missing > 0 && attempt < 4) {
            setTimeout(() => renderGrid(payload, inds, attempt + 1), 250);
        }
    }

    window.LWCharts = function (payload, selectedIndicators) {
        if (typeof LightweightCharts === "undefined") {
            console.error("LightweightCharts library not loaded");
            return "LWCharts missing";
        }
        if (!payload || !payload.charts) return "No data";

        const inds = selectedIndicators || [];
        requestAnimationFrame(() => renderGrid(payload, inds, 0));
        return "rendered";
    };

    // ---------- Fókusz modal ----------
    function renderModal(payload, inds, attempt) {
        const el = document.getElementById("modal-chart-container");
        if (!el) {
            if (attempt < 6) setTimeout(() => renderModal(payload, inds, attempt + 1), 200);
            return;
        }

        const cur = registry[MODAL_KEY];
        if (cur && cur.symbol !== payload.symbol) dispose(MODAL_KEY);

        try {
            upsert(MODAL_KEY, el, payload.data, inds, true);
            if (registry[MODAL_KEY]) registry[MODAL_KEY].symbol = payload.symbol;
        } catch (err) {
            console.error("Modal chart render failed:", payload.symbol, err);
        }
    }

    window.LWModal = function (payload, selectedIndicators) {
        if (typeof LightweightCharts === "undefined") return "LWCharts missing";

        if (!payload || !payload.symbol || !payload.data) {
            dispose(MODAL_KEY);
            return "closed";
        }

        const inds = selectedIndicators || [];
        requestAnimationFrame(() => renderModal(payload, inds, 0));
        return "rendered";
    };
})();
