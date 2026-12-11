/**
 * explore.js
 * ==========
 * Trang "Tra cứu & So sánh biến động" (web/explore.html):
 *  - Cho phép người dùng chọn 1 - 5 đồng coin (BTC, ETH, SOL, BNB, XRP, DOGE, ADA, AVAX, LINK, SUI)
 *  - Chọn khoảng thời gian bất kỳ (1h, 4h, 24h, 3 ngày, 7 ngày hoặc chọn ngày giờ cụ thể Từ lúc -> Đến lúc)
 *  - Xem tăng/giảm (%), giá mở/đóng, đỉnh/đáy kèm thời điểm lập đỉnh/đáy, so sánh tương quan % giữa các đồng,
 *    xem các cây nến biến động mạnh nhất và tải bảng CSV.
 *  - Tự động ưu tiên hệ thống Lambda khi phù hợp và kết hợp dữ liệu lịch sử sàn Binance cho các khung dài ngày.
 */

const COINS = [
    { symbol: "BTCUSDT", short: "BTC", name: "Bitcoin", color: "#F59E0B", base: 82450 },
    { symbol: "ETHUSDT", short: "ETH", name: "Ethereum", color: "#2563EB", base: 3120 },
    { symbol: "SOLUSDT", short: "SOL", name: "Solana", color: "#8B5CF6", base: 188.5 },
    { symbol: "BNBUSDT", short: "BNB", name: "BNB", color: "#D97706", base: 635 },
    { symbol: "XRPUSDT", short: "XRP", name: "XRP", color: "#0EA5E9", base: 1.485 },
    { symbol: "DOGEUSDT", short: "DOGE", name: "Dogecoin", color: "#CA8A04", base: 0.365 },
    { symbol: "ADAUSDT", short: "ADA", name: "Cardano", color: "#4F46E5", base: 0.985 },
    { symbol: "AVAXUSDT", short: "AVAX", name: "Avalanche", color: "#E11D48", base: 41.2 },
    { symbol: "LINKUSDT", short: "LINK", name: "Chainlink", color: "#1D4ED8", base: 22.8 },
    { symbol: "SUIUSDT", short: "SUI", name: "Sui", color: "#0D9488", base: 3.42 }
];

const COIN_MAP = Object.fromEntries(COINS.map((c) => [c.symbol, c]));
const DEFAULT_RENDER_API_URL = "https://lambda-lakehouse-api.onrender.com";
const BINANCE_ENDPOINTS = [
    "https://data-api.binance.vision",
    "https://api.binance.com",
    "https://api1.binance.com"
];

const INTERVAL_MS = {
    "1m": 60 * 1000,
    "5m": 5 * 60 * 1000,
    "15m": 15 * 60 * 1000,
    "1h": 60 * 60 * 1000,
    "4h": 4 * 60 * 60 * 1000
};

const EX_STATE = {
    selectedCoins: ["BTCUSDT", "ETHUSDT"],
    focusCoin: "BTCUSDT",
    preset: "24h",
    tz: "vn", // 'vn' (GMT+7) | 'utc'
    intervalSetting: "auto",
    effectiveInterval: "15m",
    sourcePref: "auto", // 'auto' | 'lambda' | 'binance'
    startMs: 0,
    endMs: 0,
    isLoading: false,
    seriesByCoin: {}, // { BTCUSDT: { source: 'lambda'|'binance'|'demo', candles: [...] } }
    resolvedLambdaUrl: null
};

/* ==================== HELPERS ==================== */

function escHtml(value) {
    return String(value ?? "").replace(/[&<>"']/g, (ch) => ({
        "&": "&amp;",
        "<": "&lt;",
        ">": "&gt;",
        '"': "&quot;",
        "'": "&#39;"
    })[ch]);
}

function toggleSidebar(open) {
    const sb = document.getElementById("sidebar");
    const bd = document.getElementById("sidebar-backdrop");
    const layout = document.querySelector(".lh-layout");
    if (!sb) return;

    const isMobile = window.innerWidth <= 960;
    if (isMobile) {
        const shouldOpen = typeof open === "boolean" ? open : !sb.classList.contains("open");
        sb.classList.toggle("open", shouldOpen);
        if (bd) bd.classList.toggle("hidden", !shouldOpen);
    } else if (layout) {
        const currentlyCollapsed = layout.classList.contains("sidebar-collapsed");
        const shouldCollapse = typeof open === "boolean" ? !open : !currentlyCollapsed;
        layout.classList.toggle("sidebar-collapsed", shouldCollapse);
        if (bd) bd.classList.add("hidden");
        window.dispatchEvent(new Event("resize"));
        setTimeout(() => window.dispatchEvent(new Event("resize")), 235);
    }
}

function fmtPrice(val) {
    if (val === null || val === undefined || Number.isNaN(Number(val))) return "--";
    const n = Number(val);
    const abs = Math.abs(n);
    let decimals = 2;
    if (abs > 0 && abs < 2) decimals = 4;
    else if (abs >= 2 && abs < 100) decimals = 3;
    return n.toLocaleString("en-US", {
        minimumFractionDigits: decimals,
        maximumFractionDigits: decimals
    });
}

function fmtNum(val, decimals = 2) {
    if (val === null || val === undefined || Number.isNaN(Number(val))) return "--";
    return Number(val).toLocaleString("en-US", {
        minimumFractionDigits: decimals,
        maximumFractionDigits: decimals
    });
}

function tzOffsetMs() {
    return EX_STATE.tz === "vn" ? 7 * 3600 * 1000 : 0;
}

function tzLabel() {
    return EX_STATE.tz === "vn" ? "GMT+7" : "UTC";
}

function toInputDateTimeString(epochMs) {
    const shifted = new Date(epochMs + tzOffsetMs());
    return shifted.toISOString().slice(0, 16);
}

function fromInputDateTimeString(val) {
    if (!val) return NaN;
    // Chuỗi YYYY-MM-DDTHH:mm hiểu theo múi giờ đang chọn (GMT+7 hoặc UTC)
    const asUtcMs = Date.parse(`${val}:00Z`);
    if (Number.isNaN(asUtcMs)) return NaN;
    return asUtcMs - tzOffsetMs();
}

function fmtTimestamp(epochMs) {
    if (!epochMs || Number.isNaN(Number(epochMs))) return "--";
    const d = new Date(Number(epochMs) + tzOffsetMs());
    return d.toISOString().replace("T", " ").slice(0, 16);
}

function toPlotIso(epochMs) {
    const d = new Date(Number(epochMs) + tzOffsetMs());
    return d.toISOString().slice(0, 19);
}

function chooseAutoInterval(rangeMs) {
    const hours = rangeMs / 3600000;
    if (hours <= 6) return "1m";
    if (hours <= 30) return "5m";
    if (hours <= 96) return "15m";
    if (hours <= 360) return "1h";
    return "4h";
}

async function fetchJsonWithTimeout(url, timeoutMs = 6000) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    try {
        const res = await fetch(url, { signal: controller.signal });
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        return await res.json();
    } finally {
        clearTimeout(timer);
    }
}

/* ==================== DATA FETCHING ==================== */

async function resolveLambdaEndpoint() {
    if (EX_STATE.resolvedLambdaUrl) return EX_STATE.resolvedLambdaUrl;

    const saved = localStorage.getItem("lh_serving_api_url");
    const autoRoute = localStorage.getItem("lh_auto_route") !== "false";
    if (!autoRoute && saved && saved.trim()) {
        EX_STATE.resolvedLambdaUrl = saved.trim().replace(/\/+$/, "");
        return EX_STATE.resolvedLambdaUrl;
    }

    const host = window.location.hostname;
    if (host === "localhost" || host === "127.0.0.1") {
        try {
            const h = await fetchJsonWithTimeout("http://localhost:8000/health", 1500);
            if (h && h.status === "healthy") {
                EX_STATE.resolvedLambdaUrl = "http://localhost:8000";
                return EX_STATE.resolvedLambdaUrl;
            }
        } catch (_) {}
    }

    try {
        const info = await fetchJsonWithTimeout(`${DEFAULT_RENDER_API_URL}/api/runtime/endpoint`, 6000);
        const dockerUrl = info?.docker?.url ? String(info.docker.url).replace(/\/+$/, "") : "";
        if (dockerUrl) {
            try {
                const dh = await fetchJsonWithTimeout(`${dockerUrl}/health`, 3000);
                if (dh && dh.status === "healthy") {
                    EX_STATE.resolvedLambdaUrl = dockerUrl;
                    return dockerUrl;
                }
            } catch (_) {}
        }
    } catch (_) {}

    EX_STATE.resolvedLambdaUrl = DEFAULT_RENDER_API_URL;
    return DEFAULT_RENDER_API_URL;
}

function aggregateCandles(candles1m, interval) {
    const bucketMs = INTERVAL_MS[interval] || 60000;
    if (bucketMs <= 60000) return candles1m;

    const groups = new Map();
    for (const c of candles1m) {
        const key = Math.floor(c.openTime / bucketMs) * bucketMs;
        let g = groups.get(key);
        if (!g) {
            g = {
                openTime: key,
                closeTime: key + bucketMs,
                open: c.open,
                high: c.high,
                low: c.low,
                close: c.close,
                volume: c.volume,
                quoteVolume: c.vwap * c.volume,
                trades: c.trades
            };
            groups.set(key, g);
        } else {
            g.high = Math.max(g.high, c.high);
            g.low = Math.min(g.low, c.low);
            g.close = c.close;
            g.volume += c.volume;
            g.quoteVolume += c.vwap * c.volume;
            g.trades += c.trades;
        }
    }

    return Array.from(groups.values())
        .sort((a, b) => a.openTime - b.openTime)
        .map((g) => ({
            openTime: g.openTime,
            closeTime: g.closeTime,
            open: g.open,
            high: g.high,
            low: g.low,
            close: g.close,
            volume: g.volume,
            vwap: g.volume > 0 ? g.quoteVolume / g.volume : g.close,
            trades: g.trades
        }));
}

async function fetchFromLambda(symbol, startMs, endMs, interval) {
    const base = await resolveLambdaEndpoint();
    const qs = `symbol=${encodeURIComponent(symbol)}&start_time=${encodeURIComponent(new Date(startMs).toISOString())}&end_time=${encodeURIComponent(new Date(endMs).toISOString())}`;
    const raw = await fetchJsonWithTimeout(`${base}/api/market?${qs}`, 12000);
    const list = Array.isArray(raw?.candles) ? raw.candles : (Array.isArray(raw?.data) ? raw.data : []);
    if (!list.length) return null;

    const candles1m = list
        .map((c) => {
            const t = Date.parse(c.window_start);
            return {
                openTime: t,
                closeTime: t + 60000,
                open: Number(c.open_price),
                high: Number(c.high_price),
                low: Number(c.low_price),
                close: Number(c.close_price),
                volume: Number(c.volume || 0),
                vwap: Number(c.vwap || c.close_price),
                trades: Number(c.trade_count || 0)
            };
        })
        .filter((c) => !Number.isNaN(c.openTime))
        .sort((a, b) => a.openTime - b.openTime);

    return aggregateCandles(candles1m, interval);
}

async function fetchFromBinance(symbol, startMs, endMs, interval) {
    const stepMs = INTERVAL_MS[interval] || 900000;
    const maxPerCall = 1000;
    const collected = [];
    let cursor = startMs;
    let safety = 0;

    while (cursor < endMs && safety < 4) {
        safety += 1;
        const qs = `symbol=${encodeURIComponent(symbol)}&interval=${encodeURIComponent(interval)}&startTime=${cursor}&endTime=${endMs}&limit=${maxPerCall}`;
        let batch = null;

        for (const host of BINANCE_ENDPOINTS) {
            try {
                batch = await fetchJsonWithTimeout(`${host}/api/v3/klines?${qs}`, 7000);
                if (Array.isArray(batch) && batch.length > 0) break;
            } catch (_) {
                batch = null;
            }
        }
        if (!Array.isArray(batch) || !batch.length) break;

        for (const k of batch) {
            const openTime = Number(k[0]);
            const vol = Number(k[5] || 0);
            const quoteVol = Number(k[7] || 0);
            const open = Number(k[1]);
            const high = Number(k[2]);
            const low = Number(k[3]);
            const close = Number(k[4]);
            collected.push({
                openTime,
                closeTime: Number(k[6]) || (openTime + stepMs),
                open,
                high,
                low,
                close,
                volume: vol,
                vwap: vol > 0 ? quoteVol / vol : (open + high + low + close) / 4,
                trades: Number(k[8] || 0)
            });
        }

        const lastOpen = Number(batch[batch.length - 1][0]);
        if (batch.length < maxPerCall || lastOpen + stepMs <= cursor) break;
        cursor = lastOpen + stepMs;
    }

    return collected.length ? collected : null;
}

function buildFallbackSeries(symbol, startMs, endMs, interval) {
    const stepMs = INTERVAL_MS[interval] || 900000;
    const count = Math.min(500, Math.max(8, Math.floor((endMs - startMs) / stepMs)));
    const meta = COIN_MAP[symbol] || { base: 100 };
    const seedBase = symbol.split("").reduce((a, ch) => a + ch.charCodeAt(0), 0);

    let price = meta.base * 0.985;
    const out = [];
    for (let i = 0; i < count; i++) {
        const t = startMs + i * stepMs;
        const s1 = Math.sin(seedBase + Math.floor(t / stepMs) * 0.37) * 10000;
        const r1 = s1 - Math.floor(s1);
        const s2 = Math.sin(seedBase * 2 + i * 1.13) * 10000;
        const r2 = s2 - Math.floor(s2);

        const move = (r1 - 0.488) * 0.012;
        const open = price;
        const close = Math.max(0.0001, open * (1 + move));
        const high = Math.max(open, close) * (1 + r2 * 0.004);
        const low = Math.min(open, close) * (1 - (1 - r2) * 0.004);
        const volume = (meta.base > 1000 ? 45 : 1800) * (0.5 + r2 * 1.6);

        out.push({
            openTime: t,
            closeTime: t + stepMs,
            open,
            high,
            low,
            close,
            volume,
            vwap: (open + high + low + close * 2) / 5,
            trades: Math.round(350 + r1 * 900)
        });
        price = close;
    }
    return out;
}

async function fetchCoinSeries(symbol, startMs, endMs, interval) {
    const nowMs = Date.now();
    const withinRecent6h = (nowMs - startMs) <= 6.2 * 3600 * 1000 && endMs >= startMs;

    if (EX_STATE.sourcePref === "lambda" || (EX_STATE.sourcePref === "auto" && withinRecent6h)) {
        try {
            const lambdaCandles = await fetchFromLambda(symbol, startMs, endMs, interval);
            // Đảm bảo dữ liệu bao phủ ít nhất 50% khoảng thời gian yêu cầu khi ở chế độ auto
            const expectedBins = Math.max(1, Math.floor((endMs - startMs) / (INTERVAL_MS[interval] || 60000)));
            if (lambdaCandles && (EX_STATE.sourcePref === "lambda" || lambdaCandles.length >= expectedBins * 0.5)) {
                return { source: "lambda", candles: lambdaCandles };
            }
        } catch (_) {
            if (EX_STATE.sourcePref === "lambda") {
                return { source: "demo", candles: buildFallbackSeries(symbol, startMs, endMs, interval) };
            }
        }
    }

    if (EX_STATE.sourcePref !== "lambda") {
        try {
            const binanceCandles = await fetchFromBinance(symbol, startMs, endMs, interval);
            if (binanceCandles && binanceCandles.length > 0) {
                return { source: "binance", candles: binanceCandles };
            }
        } catch (_) {}
    }

    return { source: "demo", candles: buildFallbackSeries(symbol, startMs, endMs, interval) };
}

/* ==================== QUERY EXECUTION ==================== */

function setStatusBanner(message, color = "var(--hybrid-blue)") {
    const box = document.getElementById("ex-status");
    const dot = document.getElementById("ex-status-dot");
    const txt = document.getElementById("ex-status-text");
    if (!box || !txt) return;
    if (!message) {
        box.classList.add("hidden");
        return;
    }
    box.classList.remove("hidden");
    dot.style.background = color;
    txt.textContent = message;
}

async function runExploreQuery() {
    if (EX_STATE.isLoading) return;

    const fromVal = document.getElementById("ex-from").value;
    const toVal = document.getElementById("ex-to").value;
    const startMs = fromInputDateTimeString(fromVal);
    const endMs = fromInputDateTimeString(toVal);

    if (Number.isNaN(startMs) || Number.isNaN(endMs) || startMs >= endMs) {
        setStatusBanner("Thời điểm 'Từ lúc' phải nhỏ hơn 'Đến lúc'. Vui lòng kiểm tra lại khoảng thời gian.", "var(--down-red)");
        return;
    }

    if (!EX_STATE.selectedCoins.length) {
        EX_STATE.selectedCoins = ["BTCUSDT"];
        renderCoinSelector();
    }
    if (!EX_STATE.selectedCoins.includes(EX_STATE.focusCoin)) {
        EX_STATE.focusCoin = EX_STATE.selectedCoins[0];
    }

    EX_STATE.startMs = startMs;
    EX_STATE.endMs = endMs;
    EX_STATE.effectiveInterval = EX_STATE.intervalSetting === "auto"
        ? chooseAutoInterval(endMs - startMs)
        : EX_STATE.intervalSetting;

    EX_STATE.isLoading = true;
    const runBtn = document.getElementById("ex-run");
    const runLbl = document.getElementById("ex-run-label");
    if (runBtn) runBtn.disabled = true;
    if (runLbl) runLbl.textContent = "Đang tải dữ liệu...";
    setStatusBanner(`Đang truy vấn ${EX_STATE.selectedCoins.length} cặp giao dịch (khung nến ${EX_STATE.effectiveInterval})...`, "var(--hybrid-blue)");

    try {
        const entries = await Promise.all(
            EX_STATE.selectedCoins.map(async (sym) => {
                const res = await fetchCoinSeries(sym, startMs, endMs, EX_STATE.effectiveInterval);
                return [sym, res];
            })
        );
        EX_STATE.seriesByCoin = Object.fromEntries(entries);
        setStatusBanner("");
        renderExploreAll();
    } catch (err) {
        setStatusBanner(`Có lỗi khi tải dữ liệu: ${err?.message || err}`, "var(--down-red)");
    } finally {
        EX_STATE.isLoading = false;
        if (runBtn) runBtn.disabled = false;
        if (runLbl) runLbl.textContent = "Truy vấn dữ liệu";
    }
}

/* ==================== UI RENDERING ==================== */

function renderCoinSelector() {
    const grid = document.getElementById("ex-coin-grid");
    const countEl = document.getElementById("ex-coin-count");
    if (countEl) countEl.textContent = `${EX_STATE.selectedCoins.length}/5`;
    if (!grid) return;

    grid.innerHTML = COINS.map((c) => {
        const active = EX_STATE.selectedCoins.includes(c.symbol);
        return `<button type="button" class="lh-coin-pill ${active ? "active" : ""}" data-sym="${c.symbol}" title="${escHtml(c.name)}">${escHtml(c.short)}</button>`;
    }).join("");

    grid.querySelectorAll("button[data-sym]").forEach((btn) => {
        btn.addEventListener("click", () => {
            const sym = btn.dataset.sym;
            const idx = EX_STATE.selectedCoins.indexOf(sym);
            if (idx >= 0) {
                if (EX_STATE.selectedCoins.length === 1) return; // Giữ ít nhất 1 đồng
                EX_STATE.selectedCoins.splice(idx, 1);
            } else {
                if (EX_STATE.selectedCoins.length >= 5) {
                    setStatusBanner("Bạn chỉ nên chọn tối đa 5 đồng cùng lúc để biểu đồ so sánh rõ ràng nhất.", "var(--provisional-amber)");
                    return;
                }
                EX_STATE.selectedCoins.push(sym);
            }
            if (!EX_STATE.selectedCoins.includes(EX_STATE.focusCoin)) {
                EX_STATE.focusCoin = EX_STATE.selectedCoins[0];
            }
            renderCoinSelector();
            runExploreQuery();
        });
    });
}

function renderExploreAll() {
    renderHeaderChips();
    renderSummaryCards();
    renderComparisonChart();
    renderFocusPillsAndChart();
    renderTopMoversTable();
    renderDetailTable();
}

function renderHeaderChips() {
    const sources = new Set(Object.values(EX_STATE.seriesByCoin).map((s) => s.source));
    const dot = document.getElementById("ex-source-dot");
    const txt = document.getElementById("ex-source-text");
    const rangeChip = document.getElementById("ex-range-chip");

    if (sources.has("lambda") && sources.size === 1) {
        dot.style.background = "var(--up-green)";
        txt.textContent = `Hệ thống Lambda · Nến ${EX_STATE.effectiveInterval}`;
    } else if (sources.has("binance")) {
        dot.style.background = "var(--hybrid-blue)";
        txt.textContent = sources.has("lambda")
            ? `Lambda + Lịch sử Binance · Nến ${EX_STATE.effectiveInterval}`
            : `Dữ liệu lịch sử Binance · Nến ${EX_STATE.effectiveInterval}`;
    } else {
        dot.style.background = "var(--provisional-amber)";
        txt.textContent = `Dữ liệu mô phỏng ngoại tuyến · Nến ${EX_STATE.effectiveInterval}`;
    }

    rangeChip.textContent = `${fmtTimestamp(EX_STATE.startMs)} → ${fmtTimestamp(EX_STATE.endMs)} (${tzLabel()})`;

    const thLabel = `Thời điểm (${tzLabel()})`;
    const mHead = document.getElementById("ex-movers-time-head");
    const dHead = document.getElementById("ex-detail-time-head");
    if (mHead) mHead.textContent = thLabel;
    if (dHead) dHead.textContent = thLabel;
}

function computeStats(candles) {
    if (!candles || !candles.length) return null;
    const first = candles[0];
    const last = candles[candles.length - 1];
    const openPrice = first.open;
    const closePrice = last.close;
    const changeAbs = closePrice - openPrice;
    const changePct = openPrice > 0 ? (changeAbs / openPrice) * 100 : 0;

    let highCandle = first;
    let lowCandle = first;
    let totalVol = 0;
    let totalQuote = 0;
    let totalTrades = 0;
    let upCandles = 0;

    for (const c of candles) {
        if (c.high > highCandle.high) highCandle = c;
        if (c.low < lowCandle.low) lowCandle = c;
        totalVol += c.volume;
        totalQuote += c.vwap * c.volume;
        totalTrades += c.trades;
        if (c.close >= c.open) upCandles += 1;
    }

    const amplitudePct = lowCandle.low > 0 ? ((highCandle.high - lowCandle.low) / lowCandle.low) * 100 : 0;
    const vwap = totalVol > 0 ? totalQuote / totalVol : closePrice;

    return {
        openPrice,
        closePrice,
        changeAbs,
        changePct,
        highPrice: highCandle.high,
        highTime: highCandle.openTime,
        lowPrice: lowCandle.low,
        lowTime: lowCandle.openTime,
        amplitudePct,
        totalVol,
        totalTrades,
        vwap,
        upCandles,
        totalCandles: candles.length
    };
}

function renderSummaryCards() {
    const wrap = document.getElementById("ex-summary");
    if (!wrap) return;

    wrap.innerHTML = EX_STATE.selectedCoins
        .map((sym) => {
            const meta = COIN_MAP[sym] || { short: sym, name: sym, color: "#2563EB" };
            const entry = EX_STATE.seriesByCoin[sym];
            const st = computeStats(entry?.candles);
            if (!st) {
                return `<div class="lh-card p-4 text-slate-400">Không có dữ liệu cho ${escHtml(sym)}</div>`;
            }

            const isUp = st.changeAbs >= 0;
            const sign = isUp ? "+" : "";
            const isFocused = EX_STATE.focusCoin === sym;
            const srcBadge = entry.source === "lambda"
                ? `<span class="lh-badge badge-green">Lambda</span>`
                : entry.source === "binance"
                    ? `<span class="lh-badge badge-blue">Binance</span>`
                    : `<span class="lh-badge badge-amber">Mẫu</span>`;

            return `<div class="lh-card p-4 cursor-pointer transition-all" data-focus-card="${sym}" style="${isFocused ? "border-color:#2563EB;box-shadow:0 0 0 2px rgba(37,99,235,0.12);" : ""}">
                <div class="flex items-center justify-between gap-2 mb-2">
                    <div class="flex items-center gap-2">
                        <span class="w-2.5 h-2.5 rounded-full inline-block" style="background:${meta.color};"></span>
                        <span class="font-bold text-[15px] text-slate-900">${escHtml(meta.short)}<span class="text-slate-400 font-medium text-[12.5px]"> / USDT</span></span>
                        <span class="text-[12px] text-slate-500">${escHtml(meta.name)}</span>
                    </div>
                    ${srcBadge}
                </div>

                <div class="flex items-baseline justify-between gap-2 mb-3 pb-2.5 border-b border-slate-100">
                    <div>
                        <div class="text-[11px] text-slate-400 font-medium">Biến động cả kỳ</div>
                        <div class="text-[22px] font-bold lh-num" style="color:${isUp ? "var(--up-green)" : "var(--down-red)"};">
                            ${isUp ? "▲" : "▼"} ${sign}${st.changePct.toFixed(2)}%
                        </div>
                    </div>
                    <div class="text-right lh-num">
                        <div class="text-[12px] font-semibold" style="color:${isUp ? "var(--up-green)" : "var(--down-red)"};">${sign}${fmtPrice(st.changeAbs)} USDT</div>
                        <div class="text-[11.5px] text-slate-500">${fmtPrice(st.openPrice)} → <strong class="text-slate-800">${fmtPrice(st.closePrice)}</strong></div>
                    </div>
                </div>

                <div class="grid grid-cols-2 gap-y-2 gap-x-3 text-[12px] lh-num">
                    <div>
                        <div class="text-slate-400 text-[11px]">Đỉnh cao nhất</div>
                        <div class="font-semibold" style="color:var(--up-green);">${fmtPrice(st.highPrice)}</div>
                        <div class="text-[10.5px] text-slate-400">${fmtTimestamp(st.highTime)}</div>
                    </div>
                    <div>
                        <div class="text-slate-400 text-[11px]">Đáy thấp nhất</div>
                        <div class="font-semibold" style="color:var(--down-red);">${fmtPrice(st.lowPrice)}</div>
                        <div class="text-[10.5px] text-slate-400">${fmtTimestamp(st.lowTime)}</div>
                    </div>
                    <div>
                        <div class="text-slate-400 text-[11px]">Biên độ Đỉnh–Đáy</div>
                        <div class="font-semibold text-slate-800">${st.amplitudePct.toFixed(2)}% <span class="text-slate-400 font-normal">(${st.upCandles}/${st.totalCandles} nến tăng)</span></div>
                    </div>
                    <div>
                        <div class="text-slate-400 text-[11px]">Tổng KL & Số lệnh</div>
                        <div class="font-semibold text-slate-800">${fmtNum(st.totalVol, 2)} · ${Math.round(st.totalTrades).toLocaleString("en-US")}</div>
                    </div>
                </div>
            </div>`;
        })
        .join("");

    wrap.querySelectorAll("[data-focus-card]").forEach((card) => {
        card.addEventListener("click", () => {
            EX_STATE.focusCoin = card.dataset.focusCard;
            renderSummaryCards();
            renderFocusPillsAndChart();
            renderDetailTable();
        });
    });
}

function renderComparisonChart() {
    const el = document.getElementById("ex-compare-chart");
    if (!el) return;

    const traces = EX_STATE.selectedCoins
        .map((sym) => {
            const meta = COIN_MAP[sym] || { short: sym, color: "#2563EB" };
            const candles = EX_STATE.seriesByCoin[sym]?.candles || [];
            if (!candles.length) return null;
            const baseOpen = candles[0].open || 1;
            return {
                type: "scatter",
                mode: "lines",
                name: `${meta.short} (%)`,
                x: candles.map((c) => toPlotIso(c.openTime)),
                y: candles.map((c) => Number((((c.close - baseOpen) / baseOpen) * 100).toFixed(3))),
                line: { color: meta.color, width: 2.2 },
                hovertemplate: `<b>${meta.short}</b>: %{y:+.2f}%<extra></extra>`
            };
        })
        .filter(Boolean);

    Plotly.react(
        el,
        traces,
        {
            paper_bgcolor: "#FFFFFF",
            plot_bgcolor: "#FFFFFF",
            margin: { l: 18, r: 58, t: 14, b: 34 },
            font: { family: "Inter, sans-serif", size: 12, color: "#474D57" },
            hovermode: "x unified",
            legend: { orientation: "h", y: 1.12, x: 0 },
            xaxis: { gridcolor: "#F1F5F9", linecolor: "#E2E8F0" },
            yaxis: {
                gridcolor: "#F1F5F9",
                linecolor: "#E2E8F0",
                side: "right",
                ticksuffix: "%",
                zeroline: true,
                zerolinecolor: "#CBD5E1",
                zerolinewidth: 1.2
            }
        },
        { responsive: true, displayModeBar: false }
    );
}

function renderFocusPillsAndChart() {
    const pillsEl = document.getElementById("ex-focus-pills");
    const chartEl = document.getElementById("ex-focus-chart");
    if (!pillsEl || !chartEl) return;

    pillsEl.innerHTML = EX_STATE.selectedCoins
        .map((sym) => {
            const meta = COIN_MAP[sym] || { short: sym };
            const active = sym === EX_STATE.focusCoin;
            return `<button type="button" class="lh-subpill ${active ? "active" : ""}" data-focus-pill="${sym}">${escHtml(meta.short)} / USDT</button>`;
        })
        .join("");

    pillsEl.querySelectorAll("[data-focus-pill]").forEach((btn) => {
        btn.addEventListener("click", () => {
            EX_STATE.focusCoin = btn.dataset.focusPill;
            renderSummaryCards();
            renderFocusPillsAndChart();
            renderDetailTable();
        });
    });

    const candles = EX_STATE.seriesByCoin[EX_STATE.focusCoin]?.candles || [];
    if (!candles.length) return;

    const xs = candles.map((c) => toPlotIso(c.openTime));
    const volColors = candles.map((c) =>
        c.close >= c.open ? "rgba(14, 203, 129, 0.55)" : "rgba(246, 70, 93, 0.55)"
    );

    Plotly.react(
        chartEl,
        [
            {
                type: "candlestick",
                name: EX_STATE.focusCoin,
                x: xs,
                open: candles.map((c) => c.open),
                high: candles.map((c) => c.high),
                low: candles.map((c) => c.low),
                close: candles.map((c) => c.close),
                increasing: { line: { color: "#0ECB81", width: 1.3 }, fillcolor: "#0ECB81" },
                decreasing: { line: { color: "#F6465D", width: 1.3 }, fillcolor: "#F6465D" },
                xaxis: "x",
                yaxis: "y"
            },
            {
                type: "scatter",
                mode: "lines",
                name: "VWAP",
                x: xs,
                y: candles.map((c) => Number(c.vwap.toFixed(4))),
                line: { color: "#2563EB", width: 1.7 },
                xaxis: "x",
                yaxis: "y",
                hovertemplate: "VWAP: %{y:,.4f}<extra></extra>"
            },
            {
                type: "bar",
                name: "Khối lượng",
                x: xs,
                y: candles.map((c) => c.volume),
                marker: { color: volColors },
                xaxis: "x",
                yaxis: "y2",
                hovertemplate: "Khối lượng: %{y:,.2f}<extra></extra>"
            }
        ],
        {
            paper_bgcolor: "#FFFFFF",
            plot_bgcolor: "#FFFFFF",
            margin: { l: 18, r: 64, t: 10, b: 34 },
            font: { family: "Inter, sans-serif", size: 11.5, color: "#474D57" },
            showlegend: false,
            hovermode: "x unified",
            xaxis: { type: "date", rangeslider: { visible: false }, gridcolor: "#F1F5F9", linecolor: "#E2E8F0" },
            yaxis: { domain: [0.27, 1.0], gridcolor: "#F1F5F9", linecolor: "#E2E8F0", side: "right" },
            yaxis2: { domain: [0.0, 0.21], gridcolor: "#F1F5F9", linecolor: "#E2E8F0", side: "right" }
        },
        { responsive: true, displayModeBar: false }
    );
}

function renderTopMoversTable() {
    const tbody = document.getElementById("ex-movers-body");
    if (!tbody) return;

    const allCandles = [];
    for (const sym of EX_STATE.selectedCoins) {
        const list = EX_STATE.seriesByCoin[sym]?.candles || [];
        for (const c of list) {
            const changePct = c.open > 0 ? ((c.close - c.open) / c.open) * 100 : 0;
            const rangePct = c.low > 0 ? ((c.high - c.low) / c.low) * 100 : 0;
            allCandles.push({ sym, ...c, changePct, rangePct });
        }
    }

    allCandles.sort((a, b) => Math.abs(b.changePct) - Math.abs(a.changePct));
    const top = allCandles.slice(0, 15);

    if (!top.length) {
        tbody.innerHTML = `<tr><td colspan="8" class="text-center text-slate-400 py-6">Chưa có dữ liệu.</td></tr>`;
        return;
    }

    tbody.innerHTML = top
        .map((r) => {
            const isUp = r.changePct >= 0;
            const sign = isUp ? "+" : "";
            return `<tr>
                <td>${escHtml(fmtTimestamp(r.openTime))}</td>
                <td class="font-semibold">${escHtml(r.sym)}</td>
                <td><span class="lh-badge ${isUp ? "badge-green" : "badge-red"}">${isUp ? "▲ Tăng" : "▼ Giảm"}</span></td>
                <td class="text-right">${fmtPrice(r.open)}</td>
                <td class="text-right font-semibold" style="color:${isUp ? "var(--up-green)" : "var(--down-red)"};">${fmtPrice(r.close)}</td>
                <td class="text-right font-bold" style="color:${isUp ? "var(--up-green)" : "var(--down-red)"};">${sign}${r.changePct.toFixed(2)}%</td>
                <td class="text-right">${r.rangePct.toFixed(2)}%</td>
                <td class="text-right">${fmtNum(r.volume, 2)}</td>
            </tr>`;
        })
        .join("");
}

function renderDetailTable() {
    const sym = EX_STATE.focusCoin;
    const candles = (EX_STATE.seriesByCoin[sym]?.candles || []).slice().reverse();
    const titleEl = document.getElementById("ex-detail-title");
    const noteEl = document.getElementById("ex-detail-note");
    const tbody = document.getElementById("ex-detail-body");

    if (titleEl) titleEl.textContent = `Bảng dữ liệu chi tiết · ${sym} (nến ${EX_STATE.effectiveInterval})`;
    if (noteEl) noteEl.textContent = `Tổng cộng ${candles.length} cây nến trong khoảng thời gian đã chọn · Mới nhất ở trên cùng.`;
    if (!tbody) return;

    if (!candles.length) {
        tbody.innerHTML = `<tr><td colspan="8" class="text-center text-slate-400 py-6">Không có dữ liệu chi tiết.</td></tr>`;
        return;
    }

    tbody.innerHTML = candles
        .slice(0, 300)
        .map((c) => {
            const pct = c.open > 0 ? ((c.close - c.open) / c.open) * 100 : 0;
            const isUp = pct >= 0;
            const sign = isUp ? "+" : "";
            return `<tr>
                <td>${escHtml(fmtTimestamp(c.openTime))}</td>
                <td class="text-right">${fmtPrice(c.open)}</td>
                <td class="text-right">${fmtPrice(c.high)}</td>
                <td class="text-right">${fmtPrice(c.low)}</td>
                <td class="text-right font-semibold" style="color:${isUp ? "var(--up-green)" : "var(--down-red)"};">${fmtPrice(c.close)}</td>
                <td class="text-right font-semibold" style="color:${isUp ? "var(--up-green)" : "var(--down-red)"};">${sign}${pct.toFixed(2)}%</td>
                <td class="text-right">${fmtNum(c.volume, 3)}</td>
                <td class="text-right">${Math.round(c.trades).toLocaleString("en-US")}</td>
            </tr>`;
        })
        .join("");
}

function downloadCsv() {
    const sym = EX_STATE.focusCoin;
    const candles = EX_STATE.seriesByCoin[sym]?.candles || [];
    if (!candles.length) return;

    const header = ["time", "symbol", "interval", "open", "high", "low", "close", "change_pct", "vwap", "volume", "trades"];
    const lines = [header.join(",")];
    for (const c of candles) {
        const pct = c.open > 0 ? (((c.close - c.open) / c.open) * 100).toFixed(4) : "0";
        lines.push([
            fmtTimestamp(c.openTime),
            sym,
            EX_STATE.effectiveInterval,
            c.open,
            c.high,
            c.low,
            c.close,
            pct,
            c.vwap.toFixed(4),
            c.volume,
            c.trades
        ].join(","));
    }

    const blob = new Blob([lines.join("\n")], { type: "text/csv;charset=utf-8;" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `${sym}_${EX_STATE.effectiveInterval}_explore.csv`;
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    URL.revokeObjectURL(url);
}

/* ==================== PRESETS & INIT ==================== */

function applyPreset(preset) {
    EX_STATE.preset = preset;
    document.querySelectorAll("#ex-preset-group .lh-seg-btn").forEach((b) => {
        b.classList.toggle("active", b.dataset.preset === preset);
    });

    if (preset === "custom") return;

    const hoursMap = { "1h": 1, "4h": 4, "24h": 24, "3d": 72, "7d": 168 };
    const hours = hoursMap[preset] || 24;
    const now = new Date();
    now.setSeconds(0, 0);
    const endMs = now.getTime();
    const startMs = endMs - hours * 3600 * 1000;

    document.getElementById("ex-from").value = toInputDateTimeString(startMs);
    document.getElementById("ex-to").value = toInputDateTimeString(endMs);
}

document.addEventListener("DOMContentLoaded", () => {
    renderCoinSelector();
    applyPreset("24h");

    document.querySelectorAll("#ex-preset-group .lh-seg-btn").forEach((btn) => {
        btn.addEventListener("click", () => {
            applyPreset(btn.dataset.preset);
            if (btn.dataset.preset !== "custom") {
                runExploreQuery();
            }
        });
    });

    document.getElementById("ex-from").addEventListener("change", () => applyPreset("custom"));
    document.getElementById("ex-to").addEventListener("change", () => applyPreset("custom"));

    document.getElementById("ex-tz").addEventListener("change", (e) => {
        // Giữ nguyên mốc epoch thực tế khi đổi múi giờ hiển thị
        const prevStart = EX_STATE.startMs || Date.now() - 24 * 3600 * 1000;
        const prevEnd = EX_STATE.endMs || Date.now();
        EX_STATE.tz = e.target.value;
        document.getElementById("ex-from").value = toInputDateTimeString(prevStart);
        document.getElementById("ex-to").value = toInputDateTimeString(prevEnd);
        renderExploreAll();
    });

    document.getElementById("ex-interval").addEventListener("change", (e) => {
        EX_STATE.intervalSetting = e.target.value;
        runExploreQuery();
    });

    document.getElementById("ex-source").addEventListener("change", (e) => {
        EX_STATE.sourcePref = e.target.value;
        runExploreQuery();
    });

    document.getElementById("ex-run").addEventListener("click", runExploreQuery);
    document.getElementById("ex-download").addEventListener("click", downloadCsv);

    runExploreQuery();
});
