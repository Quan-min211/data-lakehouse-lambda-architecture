/**
 * app.js
 * ======
 * Điều khiển giao diện Dashboard Lambda Lakehouse (Theme Sáng / Mô phỏng Binance & Streamlit).
 * Hỗ trợ:
 *  - Kết nối trực tiếp vào Serving API ở nhà (qua localhost hoặc Cloudflare Tunnel)
 *  - Tự động chuyển sang Chế độ Ngủ đông (Demo dữ liệu mẫu + Số liệu thực nghiệm chính thức) khi máy chủ tắt
 *  - Hoàn toàn không hiển thị mã nguồn / câu lệnh kỹ thuật, tập trung thuần túy vào hiển thị và truy vấn dữ liệu.
 */

const COIN_BASE_PRICES = {
    BTCUSDT: 82450.0,
    ETHUSDT: 3120.0,
    SOLUSDT: 188.5,
    BNBUSDT: 635.0,
    XRPUSDT: 1.485,
    DOGEUSDT: 0.365,
    ADAUSDT: 0.985,
    AVAXUSDT: 41.2,
    LINKUSDT: 22.8,
    SUIUSDT: 3.42
};

const DEFAULT_RENDER_API_URL = "https://lambda-lakehouse-api.onrender.com";
const PAGE_MODE = (typeof document !== "undefined" && document.body?.dataset?.pageMode === "docker")
    ? "docker"
    : "cloud";
const STORAGE_URL_KEY = PAGE_MODE === "docker" ? "lh_docker_api_url" : "lh_cloud_api_url";
const STORAGE_AUTO_KEY = "lh_docker_auto_route";

// Moi chuoi lay tu API phai qua escHtml truoc khi chen vao innerHTML (chong XSS)
function escHtml(value) {
    return String(value ?? "").replace(/[&<>"']/g, (ch) => ({
        "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"
    })[ch]);
}

function getInitialApiUrl() {
    try {
        // Khong luu ?api= vao localStorage: mot link doc hai se ghim API gia mao vinh vien
        const paramUrl = new URLSearchParams(window.location.search).get("api");
        if (paramUrl && /^https?:\/\//i.test(paramUrl.trim())) {
            return paramUrl.trim();
        }
    } catch (_) {}
    const saved = localStorage.getItem(STORAGE_URL_KEY);
    if (saved && saved.trim()) return saved.trim();
    if (PAGE_MODE === "docker") {
        return "http://localhost:8000";
    }
    return DEFAULT_RENDER_API_URL;
}

const STATE = {
    pageMode: PAGE_MODE,
    symbol: "BTCUSDT",
    minutes: 60,
    queryWindowMode: "hybrid", // 'hybrid' | 'history' | 'realtime'
    apiBaseUrl: getInitialApiUrl(),
    autoRoute: PAGE_MODE === "docker" ? (localStorage.getItem(STORAGE_AUTO_KEY) !== "false") : false,
    resolvedRouteSource: "auto", // 'docker_local' | 'docker_tunnel' | 'render_cloud' | 'manual'
    lastRouteDiscoveryMs: 0,
    autoRefresh: true,
    refreshSeconds: 10,
    refreshTimer: null,
    activeTab: "none",
    activeStatId: "stat-vwap",
    activeStatLabel: "Giá bình quân (VWAP)",
    activeStatColor: "var(--hybrid-blue)",
    activeBenchSubtab: "hourly",
    monitorHours: 48,
    monitorRuns: [],
    benchmarks: null,
    isRunningMonitor: false,
    isLive: false,
    isWaking: false,
    serverMode: "hibernating",
    showVwap: true,
    showSpikes: true,
    showWatermark: true,

    // Data payloads
    marketPayload: null,
    reconItems: [],
    quarantineItems: [],
    systemStatus: null,
    latestSpeed: null,
    alerts: []
};

/* ==================== FORMATTING HELPERS ==================== */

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

function fmtTimeShort(isoStr) {
    if (!isoStr) return "--:--:--";
    const clean = String(isoStr).replace("T", " ").replace("Z", "");
    return clean.length >= 19 ? clean.slice(11, 19) : clean;
}

function fmtDateTimeUTC(isoStr) {
    if (!isoStr) return "--";
    const clean = String(isoStr).replace("T", " ").replace("Z", "");
    return clean.slice(0, 19);
}

function formatLagVi(seconds) {
    if (seconds === null || seconds === undefined || Number.isNaN(Number(seconds))) return "--";
    const s = Math.max(0, Number(seconds));
    if (s >= 86400) return `${(s / 86400).toFixed(1)} ngày`;
    if (s >= 3600) return `${(s / 3600).toFixed(1)} giờ`;
    if (s >= 60) return `${Math.round(s / 60)} phút`;
    return `${Math.round(s)} giây`;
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

/* ==================== DETERMINISTIC DEMO DATA GENERATOR (HIBERNATION FALLBACK) ==================== */

function seededRandom(seed) {
    const x = Math.sin(seed) * 10000;
    return x - Math.floor(x);
}

function buildDemoDataset(symbol, minutes, windowMode) {
    const now = new Date();
    now.setUTCSeconds(0, 0);

    // Watermark W sits 12 minutes behind now
    const watermarkDate = new Date(now.getTime() - 12 * 60 * 1000);
    let endTime = new Date(now.getTime());
    let startTime = new Date(endTime.getTime() - minutes * 60 * 1000);

    let queryCase = "case3_hybrid";
    if (windowMode === "history") {
        endTime = new Date(watermarkDate.getTime());
        startTime = new Date(endTime.getTime() - minutes * 60 * 1000);
        queryCase = "case1_history";
    } else if (windowMode === "realtime") {
        startTime = new Date(watermarkDate.getTime());
        endTime = new Date(now.getTime());
        queryCase = "case2_realtime";
    }

    const totalCandles = Math.max(5, Math.round((endTime - startTime) / 60000));
    const basePrice = COIN_BASE_PRICES[symbol] || 100.0;
    const symSeed = symbol.split("").reduce((acc, c) => acc + c.charCodeAt(0), 0);

    const data = [];
    const recon = [];
    let prevClose = basePrice * (1 - 0.004);
    let batchCount = 0;
    let speedCount = 0;

    for (let i = 0; i < totalCandles; i++) {
        const wStart = new Date(startTime.getTime() + i * 60000);
        const wEnd = new Date(wStart.getTime() + 60000);
        const isFinal = wEnd <= watermarkDate;

        const r1 = seededRandom(symSeed + Math.floor(wStart.getTime() / 60000));
        const r2 = seededRandom(symSeed * 3 + i + 17);
        const isSpike = i === Math.floor(totalCandles * 0.38) || i === Math.floor(totalCandles * 0.78);

        const pctMove = isSpike
            ? (r1 > 0.45 ? 0.0235 : -0.022)
            : (r1 - 0.492) * 0.0042;

        const open = prevClose;
        const close = Math.max(basePrice * 0.5, open * (1 + pctMove));
        const wickUp = Math.abs(close - open) * (0.35 + r2 * 0.9) + basePrice * 0.0005;
        const wickDown = Math.abs(close - open) * (0.35 + (1 - r2) * 0.9) + basePrice * 0.0005;
        const high = Math.max(open, close) + wickUp;
        const low = Math.max(0.0001, Math.min(open, close) - wickDown);
        const vwap = (open + high + low + close * 2) / 5;
        const volume = (basePrice > 1000 ? 18 : 950) * (0.6 + r2 * 1.4) * (isSpike ? 3.2 : 1.0);
        const tradeCount = Math.round(280 + r1 * 640 + (isSpike ? 1450 : 0));

        if (isFinal) batchCount++;
        else speedCount++;

        data.push({
            window_start: wStart.toISOString(),
            window_end: wEnd.toISOString(),
            symbol,
            open_price: Number(open.toFixed(4)),
            high_price: Number(high.toFixed(4)),
            low_price: Number(low.toFixed(4)),
            close_price: Number(close.toFixed(4)),
            vwap: Number(vwap.toFixed(4)),
            volume: Number(volume.toFixed(4)),
            trade_count: tradeCount,
            is_spike: isSpike,
            is_final: isFinal,
            source: isFinal ? "batch" : "speed"
        });

        // Build reconciliation entry
        if (isFinal) {
            const healed = i % 5 === 0;
            const driftSign = r1 > 0.5 ? 1 : -1;
            const speedVwap = healed ? vwap + driftSign * basePrice * 0.00042 : vwap;
            const speedVol = healed ? volume * (1 - 0.014) : volume;
            const vwapDelta = Math.abs(vwap - speedVwap);
            const volDriftPct = volume > 0 ? (Math.abs(volume - speedVol) / volume) * 100 : 0;

            recon.push({
                window_start: wStart.toISOString(),
                window_end: wEnd.toISOString(),
                batch_vwap: Number(vwap.toFixed(4)),
                speed_vwap: Number(speedVwap.toFixed(4)),
                vwap_delta: Number(vwapDelta.toFixed(4)),
                batch_volume: Number(volume.toFixed(4)),
                speed_volume: Number(speedVol.toFixed(4)),
                volume_drift_pct: Number(volDriftPct.toFixed(4)),
                reconciliation_status: healed ? "RECONCILED_AND_HEALED" : "MATCHED",
                is_reconciled: true
            });
        } else {
            recon.push({
                window_start: wStart.toISOString(),
                window_end: wEnd.toISOString(),
                batch_vwap: null,
                speed_vwap: Number(vwap.toFixed(4)),
                vwap_delta: null,
                batch_volume: null,
                speed_volume: Number(volume.toFixed(4)),
                volume_drift_pct: null,
                reconciliation_status: "PROVISIONAL_ONLY",
                is_reconciled: false
            });
        }

        prevClose = close;
    }

    let reconStatus = "PARTIALLY_RECONCILED";
    if (queryCase === "case1_history") reconStatus = "RECONCILED";
    else if (queryCase === "case2_realtime") reconStatus = "PROVISIONAL";

    const marketPayload = {
        symbol,
        metadata: {
            query_case: queryCase,
            watermark_used: watermarkDate.toISOString(),
            reconciliation_status: reconStatus,
            batch_candles_count: batchCount,
            speed_candles_count: speedCount
        },
        data
    };

    const quarantineDemo = [
        {
            quarantined_at: new Date(now.getTime() - 8 * 60000).toISOString(),
            symbol,
            trade_id: 984512031,
            price: -12.5,
            quantity: 0.42,
            reason: "INVALID_PRICE"
        },
        {
            quarantined_at: new Date(now.getTime() - 19 * 60000).toISOString(),
            symbol: "ETHUSDT",
            trade_id: 984509814,
            price: 3118.4,
            quantity: 0.0,
            reason: "INVALID_QUANTITY"
        },
        {
            quarantined_at: new Date(now.getTime() - 34 * 60000).toISOString(),
            symbol: "SOLUSDT",
            trade_id: -1,
            price: 188.2,
            quantity: 14.5,
            reason: "INVALID_TRADE_ID"
        },
        {
            quarantined_at: new Date(now.getTime() - 47 * 60000).toISOString(),
            symbol: "BTCUSDT",
            trade_id: 984499102,
            price: 0.0,
            quantity: 0.18,
            reason: "INVALID_PRICE"
        }
    ];

    const lastCandle = data[data.length - 1];
    const alertsDemo = data
        .filter((d) => d.is_spike)
        .slice(-3)
        .reverse()
        .map((d) => ({
            timestamp: d.window_start,
            severity: "WARNING",
            alert_type: "PRICE_SPIKE",
            symbol: d.symbol,
            message: `Biên độ giá biến động mạnh trong cửa sổ 1 phút (Đóng cửa: ${fmtPrice(d.close_price)} USDT)`
        }));

    return {
        marketPayload,
        reconItems: recon.slice().reverse(),
        quarantineItems: quarantineDemo,
        systemStatus: {
            status: "hibernating",
            watermark: {
                watermark_time: watermarkDate.toISOString(),
                freshness_lag_seconds: 720
            },
            dependencies: [
                { name: "clickhouse", status: "hibernating" },
                { name: "redis", status: "hibernating" },
                { name: "kafka", status: "hibernating" },
                { name: "tidb", status: "scale-to-zero" }
            ]
        },
        latestSpeed: {
            cache_status: "demo",
            candle: lastCandle
        },
        alerts: alertsDemo
    };
}

/* ==================== API FETCHING & HYBRID HIBERNATION DETECTION ==================== */

async function fetchJsonWithTimeout(url, timeoutMs = 4000) {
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

function normalizeMarketPayload(raw) {
    if (!raw) return null;
    if (Array.isArray(raw.data)) return raw;

    const rawCandles = Array.isArray(raw.candles) ? raw.candles : [];
    const qMap = {
        1: "case1_history",
        2: "case2_realtime",
        3: "case3_hybrid",
        CASE_1_HISTORY: "case1_history",
        CASE_2_REALTIME: "case2_realtime",
        CASE_3_HYBRID: "case3_hybrid"
    };
    const stMap = {
        Reconciled: "RECONCILED",
        Provisional: "PROVISIONAL",
        "Partially Reconciled": "PARTIALLY_RECONCILED",
        RECONCILED: "RECONCILED",
        PROVISIONAL: "PROVISIONAL",
        PARTIALLY_RECONCILED: "PARTIALLY_RECONCILED"
    };

    const data = rawCandles.map((c) => {
        const isFinal = c.status === "Reconciled" || c.status === "RECONCILED" || c.is_final === true;
        return {
            window_start: c.window_start,
            window_end: c.window_end,
            symbol: c.symbol,
            open_price: Number(c.open_price),
            high_price: Number(c.high_price),
            low_price: Number(c.low_price),
            close_price: Number(c.close_price),
            vwap: Number(c.vwap),
            volume: Number(c.volume),
            trade_count: Number(c.trade_count || 0),
            is_spike: Boolean(c.is_spike),
            is_final: isFinal,
            source: isFinal ? "batch" : "speed"
        };
    });

    return {
        symbol: raw.symbol,
        metadata: {
            query_case: qMap[raw.query_case] || "case3_hybrid",
            watermark_used: raw.watermark || null,
            reconciliation_status: stMap[raw.overall_status] || "PARTIALLY_RECONCILED",
            batch_candles_count: Number(raw.source_breakdown?.batch ?? data.filter((d) => d.is_final).length),
            speed_candles_count: Number(raw.source_breakdown?.speed ?? data.filter((d) => !d.is_final).length),
            reconciliation_delta: raw.reconciliation_delta
        },
        data
    };
}

function applyEmptyDockerOfflineState() {
    STATE.isLive = false;
    STATE.serverMode = "offline";
    STATE.marketPayload = { symbol: STATE.symbol, metadata: {}, data: [] };
    STATE.reconItems = [];
    STATE.quarantineItems = [];
    STATE.systemStatus = null;
    STATE.latestSpeed = null;
    STATE.alerts = [];
    STATE.monitorRuns = [];
}

async function resolveActiveBackendUrl() {
    // Trang 1 (Cloud 24/7): cố định kết nối Render Cloud, luôn độc lập với máy bàn
    if (PAGE_MODE === "cloud") {
        STATE.resolvedRouteSource = "render_cloud";
        return (STATE.apiBaseUrl || DEFAULT_RENDER_API_URL).replace(/\/+$/, "");
    }

    // Trang 2 (Hệ thống Lambda · Máy bàn): CHỈ tìm cụm Docker trên máy bàn, tuyệt đối không fallback sang Render
    if (!STATE.autoRoute) {
        STATE.resolvedRouteSource = "manual";
        return (STATE.apiBaseUrl || "").replace(/\/+$/, "");
    }

    const nowMs = Date.now();
    if (STATE.isLive && (nowMs - STATE.lastRouteDiscoveryMs) < 25000 && STATE.apiBaseUrl) {
        return STATE.apiBaseUrl.replace(/\/+$/, "");
    }

    // 1. Ưu tiên endpoint Docker đã đăng ký trên Render/TiDB để mọi máy xem đều dùng chung tunnel.
    try {
        const runtimeInfo = await fetchJsonWithTimeout(`${DEFAULT_RENDER_API_URL}/api/runtime/endpoint`, 12000);
        const dockerUrl = runtimeInfo?.docker?.url ? String(runtimeInfo.docker.url).replace(/\/+$/, "") : "";
        if (dockerUrl && runtimeInfo?.docker?.reachable !== false) {
            // Runtime endpoint is health-checked server-side by Render; avoids mobile browser CORS/preflight failures.
            if (runtimeInfo?.docker?.mode !== "tidb_cloud") {
                STATE.apiBaseUrl = dockerUrl;
                STATE.resolvedRouteSource = "docker_tunnel";
                STATE.lastRouteDiscoveryMs = nowMs;
                const inp = document.getElementById("api-url-input");
                if (inp) inp.value = STATE.apiBaseUrl;
                return STATE.apiBaseUrl;
            }
        }
    } catch (_) {}

    // 2. Fallback localhost chỉ dùng khi không có tunnel đã đăng ký.
    try {
        const localHealth = await fetchJsonWithTimeout("http://localhost:8000/health", 1800);
        if (localHealth && localHealth.status === "healthy" && localHealth.mode !== "tidb_cloud") {
            STATE.apiBaseUrl = "http://localhost:8000";
            STATE.resolvedRouteSource = "docker_local";
            STATE.lastRouteDiscoveryMs = nowMs;
            const inp = document.getElementById("api-url-input");
            if (inp) inp.value = STATE.apiBaseUrl;
            return STATE.apiBaseUrl;
        }
    } catch (_) {}

    // Không tìm thấy máy bàn đang chạy -> trả rỗng để hiển thị trạng thái "Hệ thống chưa bật"
    STATE.resolvedRouteSource = "docker_offline";
    return "";
}

async function refreshDashboardData() {
    // Khởi tạo màn hình lần đầu tiên
    if (!STATE.marketPayload) {
        if (PAGE_MODE === "docker") {
            applyEmptyDockerOfflineState();
            STATE.isWaking = true;
            renderAll();
        } else {
            const demoInit = buildDemoDataset(STATE.symbol, STATE.minutes, STATE.queryWindowMode);
            STATE.marketPayload = demoInit.marketPayload;
            STATE.reconItems = demoInit.reconItems;
            STATE.quarantineItems = demoInit.quarantineItems;
            STATE.systemStatus = demoInit.systemStatus;
            STATE.latestSpeed = demoInit.latestSpeed;
            STATE.alerts = demoInit.alerts;
            STATE.isWaking = true;
            renderAll();
        }
    }

    const base = await resolveActiveBackendUrl();
    const isRenderUrl = base.includes(".onrender.com");

    let liveOk = false;
    let healthPayload = null;
    if (base) {
        try {
            healthPayload = await fetchJsonWithTimeout(`${base}/health`, isRenderUrl && !STATE.isLive ? 45000 : 4000);
            if (healthPayload && healthPayload.status === "healthy") {
                // Trang Docker từ chối nhận nhầm máy chủ Render Cloud
                if (PAGE_MODE === "docker" && healthPayload.mode === "tidb_cloud") {
                    liveOk = false;
                } else {
                    liveOk = true;
                }
            }
        } catch (_) {
            liveOk = false;
        }
    }

    STATE.isWaking = false;

    if (liveOk) {
        try {
            const statusRes = await fetchJsonWithTimeout(`${base}/api/system/status`, 8000).catch(() => null);
            const now = new Date();
            let endIso = now.toISOString();
            let startIso = new Date(now.getTime() - STATE.minutes * 60000).toISOString();

            const wmIso = statusRes?.watermark?.watermark_time;
            if (wmIso) {
                const wmDate = new Date(wmIso);
                if (!Number.isNaN(wmDate.getTime())) {
                    if (STATE.queryWindowMode === "history") {
                        endIso = wmDate.toISOString();
                        startIso = new Date(wmDate.getTime() - STATE.minutes * 60000).toISOString();
                    } else if (STATE.queryWindowMode === "realtime" && wmDate < now) {
                        startIso = wmDate.toISOString();
                        endIso = now.toISOString();
                    }
                }
            }

            const qs = `symbol=${encodeURIComponent(STATE.symbol)}&start_time=${encodeURIComponent(startIso)}&end_time=${encodeURIComponent(endIso)}`;
            const [rawMarket, recon, dq, speed, alerts, monitorHist, liveBench] = await Promise.all([
                fetchJsonWithTimeout(`${base}/api/market?${qs}`, 10000),
                fetchJsonWithTimeout(`${base}/api/reconciliation?${qs}`, 10000).catch(() => []),
                fetchJsonWithTimeout(`${base}/api/dq/quarantine?limit=200`, 6000).catch(() => ({ records: [] })),
                fetchJsonWithTimeout(`${base}/api/speed/latest?symbol=${encodeURIComponent(STATE.symbol)}`, 6000).catch(() => null),
                fetchJsonWithTimeout(`${base}/api/system/alerts?limit=30`, 6000).catch(() => ({ alerts: [] })),
                fetchJsonWithTimeout(`${base}/api/monitor/history?hours=${STATE.monitorHours}&auto=true`, 12000).catch(() => ({ runs: [] })),
                fetchJsonWithTimeout(`${base}/api/benchmarks/summary`, 6000).catch(() => null)
            ]);

            const market = normalizeMarketPayload(rawMarket) || { symbol: STATE.symbol, metadata: {}, data: [] };
            if (PAGE_MODE === "docker" || (Array.isArray(market.data) && market.data.length > 0)) {
                const becameLive = !STATE.isLive;
                STATE.isLive = true;
                // Bao cho danh sach symbol cap nhat ngay khi vua ket noi (khong doi interval 15s)
                if (becameLive) document.dispatchEvent(new Event("lh:live"));
                STATE.serverMode = healthPayload?.mode || statusRes?.mode || (PAGE_MODE === "docker" ? "local_lakehouse" : "tidb_cloud");
                STATE.marketPayload = market;
                const reconList = Array.isArray(recon)
                    ? recon
                    : (Array.isArray(recon?.report) ? recon.report : (Array.isArray(recon?.items) ? recon.items : []));
                STATE.reconItems = reconList.slice().reverse();
                STATE.quarantineItems = Array.isArray(dq?.records)
                    ? dq.records
                    : (Array.isArray(dq?.items) ? dq.items : []);
                STATE.systemStatus = statusRes;
                STATE.latestSpeed = speed;
                STATE.alerts = Array.isArray(alerts?.alerts) ? alerts.alerts : (Array.isArray(alerts) ? alerts : []);
                if (Array.isArray(monitorHist?.runs)) {
                    STATE.monitorRuns = monitorHist.runs;
                }
                if (liveBench && Array.isArray(liveBench?.bm1_latency?.scenarios) && liveBench.bm1_latency.scenarios.length > 0) {
                    STATE.benchmarks = liveBench;
                } else if (liveBench?.medallion_ops?.total_runs > 0 && window.OFFICIAL_BENCHMARKS) {
                    STATE.benchmarks = {
                        ...window.OFFICIAL_BENCHMARKS,
                        source: liveBench.source || "live_logs",
                        generated_at: liveBench.generated_at || window.OFFICIAL_BENCHMARKS.generated_at,
                        medallion_ops: liveBench.medallion_ops,
                        iceberg_maintenance: liveBench.iceberg_maintenance,
                    };
                }
                renderAll();
                return;
            }
        } catch (_) {
            // Chuyển xuống trạng thái offline bên dưới
        }
    }

    // Khi không kết nối được máy chủ đích
    if (PAGE_MODE === "docker") {
        applyEmptyDockerOfflineState();
        renderAll();
        return;
    }

    // Trang Cloud 24/7: dự phòng dữ liệu mẫu nếu Render tạm thời không phản hồi
    STATE.isLive = false;
    const demo = buildDemoDataset(STATE.symbol, STATE.minutes, STATE.queryWindowMode);
    STATE.marketPayload = demo.marketPayload;
    STATE.reconItems = demo.reconItems;
    STATE.quarantineItems = demo.quarantineItems;
    STATE.systemStatus = demo.systemStatus;
    STATE.latestSpeed = demo.latestSpeed;
    STATE.alerts = demo.alerts;
    renderAll();
}

/* ==================== UI RENDERING ==================== */

function renderAll() {
    renderTopbarAndSidebarStatus();
    renderTickerHeader();
    renderWatermarkBar();
    renderMainCandlestickChart();
    if (STATE.activeTab === "recon") renderReconciliationTab();
    if (STATE.activeTab === "bench") renderBenchmarkTab();
    if (STATE.activeTab === "dq") renderDataQualityTab();
    if (STATE.activeTab === "system") renderSystemTab();
    if (STATE.activeTab === "spike") renderSpikeTab();

    const nowUtc = new Date().toISOString().replace("T", " ").slice(0, 19);
    const footerEl = document.getElementById("footer-updated-at");
    if (footerEl) footerEl.textContent = `Cập nhật: ${nowUtc} UTC`;
}

function renderTopbarAndSidebarStatus() {
    const srcDot = document.getElementById("chip-source-dot");
    const srcText = document.getElementById("chip-source-text");
    const healthDot = document.getElementById("chip-health-dot");
    const healthText = document.getElementById("chip-health-text");
    const sbSummary = document.getElementById("sidebar-mode-summary");
    const autoBadge = document.getElementById("conn-auto-badge");
    const reconSub = document.getElementById("recon-mode-subtitle");
    const offlineBanner = document.getElementById("docker-offline-banner");

    if (offlineBanner) {
        offlineBanner.classList.toggle("hidden", !(PAGE_MODE === "docker" && !STATE.isLive && !STATE.isWaking));
    }

    if (PAGE_MODE === "docker") {
        if (autoBadge) {
            if (!STATE.autoRoute) {
                autoBadge.textContent = "Thủ công";
                autoBadge.className = "lh-badge badge-slate";
            } else if (STATE.isLive && STATE.resolvedRouteSource === "docker_local") {
                autoBadge.textContent = "Localhost:8000";
                autoBadge.className = "lh-badge badge-green";
            } else if (STATE.isLive && STATE.resolvedRouteSource === "docker_tunnel") {
                autoBadge.textContent = "Đang hoạt động";
                autoBadge.className = "lh-badge badge-green";
            } else {
                autoBadge.textContent = "Chưa bật";
                autoBadge.className = "lh-badge badge-slate";
            }
        }

        if (STATE.isWaking) {
            srcDot.style.background = "var(--hybrid-blue)";
            srcText.textContent = "Đang tìm cụm Docker...";
            healthDot.style.background = "#94A3B8";
            healthText.textContent = "Đang kiểm tra";
            if (sbSummary) {
                sbSummary.innerHTML = `<span style="color:#1D4ED8;font-weight:600;">● Đang kiểm tra kết nối...</span> Tìm cổng localhost:8000 hoặc đường hầm Cloudflare.`;
            }
        } else if (STATE.isLive) {
            srcDot.style.background = "var(--up-green)";
            srcText.textContent = "Hệ thống Lambda · Đang hoạt động";
            const st = String(STATE.systemStatus?.status || "ok").toLowerCase();
            healthDot.style.background = (st === "ok" || st === "healthy") ? "var(--up-green)" : "var(--provisional-amber)";
            healthText.textContent = (st === "ok" || st === "healthy") ? "Cụm Docker ổn định" : "Hoạt động một phần";
            if (sbSummary) {
                sbSummary.innerHTML = `<span style="color:#057A4B;font-weight:600;">● Hệ thống đang bật:</span> Đọc số liệu thật từ Kafka, Spark Streaming, Iceberg &amp; ClickHouse.`;
            }
            if (reconSub) {
                reconSub.textContent = "Đối soát thực tế từng cửa sổ 1 phút giữa nến tạm tính từ Spark Streaming và nến chuẩn từ Spark Batch.";
            }
        } else {
            srcDot.style.background = "#94A3B8";
            srcText.textContent = "Hệ thống chưa bật · Để trống dữ liệu";
            healthDot.style.background = "#94A3B8";
            healthText.textContent = "Hệ thống đang tắt";
            if (sbSummary) {
                sbSummary.innerHTML = `<span style="color:#64748B;font-weight:600;">● Hệ thống chưa bật:</span> Không có dữ liệu hiển thị. Khởi động cụm Docker để bắt đầu.`;
            }
            if (reconSub) {
                reconSub.textContent = "Hệ thống đang tắt — toàn bộ bảng đối soát để trống.";
            }
        }
        return;
    }

    // PAGE_MODE === "cloud"
    if (autoBadge) {
        autoBadge.textContent = "Render 24/7";
        autoBadge.className = "lh-badge badge-blue";
    }

    if (STATE.isWaking) {
        srcDot.style.background = "var(--hybrid-blue)";
        srcText.textContent = "Đang đánh thức Cloud (~20s)...";
        healthDot.style.background = "var(--provisional-amber)";
        healthText.textContent = "Đang đồng bộ Binance";
        if (sbSummary) {
            sbSummary.innerHTML = `<span style="color:#1D4ED8;font-weight:600;">● Đang đánh thức Render &amp; TiDB Cloud...</span> Tự động chuyển sang dữ liệu trực tiếp ngay khi sẵn sàng.`;
        }
    } else if (STATE.isLive) {
        srcDot.style.background = "var(--hybrid-blue)";
        srcText.textContent = "Cloud 24/7 · Giá Binance trực tiếp";
        healthDot.style.background = "var(--up-green)";
        healthText.textContent = "Render & TiDB ổn định";
        if (sbSummary) {
            sbSummary.innerHTML = `<span style="color:#1D4ED8;font-weight:600;">● Chạy liên tục 24/24 trên Cloud:</span> Lấy giá thật từ sàn Binance qua Query Merger (độ lệch trước mốc W là mô phỏng minh họa).`;
        }
        if (reconSub) {
            reconSub.textContent = "Bản Cloud 24/7: lấy giá trực tiếp từ sàn Binance, mô phỏng mốc chốt sổ W và độ lệch tạm tính để minh họa thuật toán ghép nối.";
        }
    } else {
        srcDot.style.background = "var(--provisional-amber)";
        srcText.textContent = "Chế độ Ngủ đông · Dữ liệu mẫu";
        healthDot.style.background = "#94A3B8";
        healthText.textContent = "Máy chủ đang nghỉ";
        if (sbSummary) {
            sbSummary.innerHTML = `<span style="color:#B45309;font-weight:600;">● Ngoại tuyến:</span> Hiển thị dữ liệu mẫu cục bộ &amp; báo cáo thực nghiệm Chương 4.`;
        }
    }
}

function syncActiveTickerStat() {
    const activeLabelEl = document.getElementById("stat-active-label");
    const activeValueEl = document.getElementById("stat-active-value");
    const srcEl = document.getElementById(STATE.activeStatId || "stat-vwap");
    if (activeLabelEl) activeLabelEl.textContent = STATE.activeStatLabel || "Giá bình quân (VWAP)";
    if (activeValueEl) {
        const txt = srcEl ? srcEl.textContent : "--";
        activeValueEl.textContent = txt;
        activeValueEl.style.color = txt === "--" ? "var(--text-muted)" : (STATE.activeStatColor || "var(--text-primary)");
    }
}

function renderTickerHeader() {
    const rows = STATE.marketPayload?.data || [];
    const sym = STATE.symbol;
    const baseCoin = sym.replace("USDT", "");

    document.getElementById("ticker-symbol-label").innerHTML =
        `<strong class="text-slate-900 text-[15px]">${escHtml(baseCoin)}</strong> / USDT · 1m`;

    if (!rows.length) {
        const priceEl = document.getElementById("ticker-price");
        priceEl.textContent = "--";
        priceEl.style.color = "var(--text-muted)";
        const pillEl = document.getElementById("ticker-delta-pill");
        pillEl.textContent = "--";
        pillEl.className = "lh-badge badge-slate lh-num";
        const badgeEl = document.getElementById("ticker-candle-badge");
        badgeEl.textContent = STATE.isLive ? "Chưa có nến" : "Hệ thống chưa bật";
        badgeEl.className = "lh-badge badge-slate";
        ["stat-open", "stat-high", "stat-low", "stat-vwap", "stat-volume", "stat-trades"].forEach((id) => {
            const el = document.getElementById(id);
            if (el) el.textContent = "--";
        });
        syncActiveTickerStat();
        return;
    }

    const first = rows[0];
    const last = rows[rows.length - 1];
    const openFirst = Number(first.open_price || last.open_price || 0);
    const closeLast = Number(last.close_price || 0);
    const delta = closeLast - openFirst;
    const deltaPct = openFirst > 0 ? (delta / openFirst) * 100 : 0;
    const isUp = delta >= 0;

    const highMax = Math.max(...rows.map((r) => Number(r.high_price || 0)));
    const lowMin = Math.min(...rows.map((r) => Number(r.low_price || 0)));
    const totalVol = rows.reduce((acc, r) => acc + Number(r.volume || 0), 0);
    const totalTrades = rows.reduce((acc, r) => acc + Number(r.trade_count || 0), 0);
    const weightedNotional = rows.reduce((acc, r) => acc + Number(r.vwap || r.close_price || 0) * Number(r.volume || 0), 0);
    const overallVwap = totalVol > 0 ? weightedNotional / totalVol : Number(last.vwap || closeLast);

    const priceEl = document.getElementById("ticker-price");
    priceEl.textContent = fmtPrice(closeLast);
    priceEl.style.color = isUp ? "var(--up-green)" : "var(--down-red)";

    const pillEl = document.getElementById("ticker-delta-pill");
    const sign = isUp ? "+" : "";
    pillEl.textContent = `${sign}${fmtPrice(delta)} (${sign}${deltaPct.toFixed(2)}%)`;
    pillEl.className = `lh-badge lh-num ${isUp ? "badge-green" : "badge-red"}`;

    const badgeEl = document.getElementById("ticker-candle-badge");
    if (last.is_final || last.source === "batch") {
        badgeEl.textContent = "Đã chốt sổ";
        badgeEl.className = "lh-badge badge-green";
    } else {
        badgeEl.textContent = "Tạm tính";
        badgeEl.className = "lh-badge badge-amber";
    }

    document.getElementById("stat-open").textContent = fmtPrice(openFirst);
    document.getElementById("stat-high").textContent = fmtPrice(highMax);
    document.getElementById("stat-low").textContent = fmtPrice(lowMin);
    document.getElementById("stat-vwap").textContent = fmtPrice(overallVwap);
    document.getElementById("stat-volume").textContent = fmtNum(totalVol, 2);
    document.getElementById("stat-trades").textContent = Math.round(totalTrades).toLocaleString("en-US");
    syncActiveTickerStat();
}

function renderWatermarkBar() {
    if (PAGE_MODE === "docker" && !STATE.isLive) {
        document.getElementById("wm-route-title").textContent = "--";
        const statusBadge = document.getElementById("wm-status-badge");
        statusBadge.textContent = "Chưa bật hệ thống";
        statusBadge.className = "lh-badge badge-slate";
        document.getElementById("wm-bar-batch").style.width = "0%";
        document.getElementById("wm-bar-speed").style.width = "0%";
        document.getElementById("wm-candle-split").textContent = "-- nến chuẩn · -- nến tạm tính";
        document.getElementById("wm-time-clock").textContent = "--:--:--";
        document.getElementById("wm-time-date").textContent = "Hệ thống đang tắt";
        document.getElementById("wm-lag-value").textContent = "--";
        const driftEl = document.getElementById("wm-drift-value");
        driftEl.textContent = "--";
        driftEl.style.color = "var(--text-muted)";
        document.getElementById("wm-drift-note").textContent = "Chưa có dữ liệu đối soát";
        return;
    }

    const meta = STATE.marketPayload?.metadata || {};
    const qCase = String(meta.query_case || "case3_hybrid");
    const reconStatus = String(meta.reconciliation_status || "PARTIALLY_RECONCILED");
    const batchN = Number(meta.batch_candles_count || 0);
    const speedN = Number(meta.speed_candles_count || 0);
    const total = Math.max(1, batchN + speedN);

    const routeLabels = {
        case1_history: "Trường hợp 1 · Lịch sử chuẩn tắc",
        case2_realtime: "Trường hợp 2 · Thời gian thực",
        case3_hybrid: "Trường hợp 3 · Kết hợp hai luồng"
    };
    document.getElementById("wm-route-title").textContent = routeLabels[qCase] || qCase;

    const statusBadge = document.getElementById("wm-status-badge");
    if (reconStatus === "RECONCILED") {
        statusBadge.textContent = "Đã chốt sổ 100%";
        statusBadge.className = "lh-badge badge-green";
    } else if (reconStatus === "PROVISIONAL") {
        statusBadge.textContent = "Đang tạm tính";
        statusBadge.className = "lh-badge badge-amber";
    } else {
        statusBadge.textContent = "Đối soát một phần";
        statusBadge.className = "lh-badge badge-blue";
    }

    const batchPct = Math.round((batchN / total) * 100);
    const speedPct = 100 - batchPct;
    document.getElementById("wm-bar-batch").style.width = `${batchPct}%`;
    document.getElementById("wm-bar-speed").style.width = `${speedPct}%`;
    document.getElementById("wm-candle-split").textContent = `${batchN} nến chuẩn · ${speedN} nến tạm tính`;

    const wmStr = meta.watermark_used || STATE.systemStatus?.watermark?.watermark_time;
    if (wmStr) {
        document.getElementById("wm-time-clock").textContent = fmtTimeShort(wmStr);
        document.getElementById("wm-time-date").textContent = `${String(wmStr).slice(0, 10)} UTC`;
        const wmMs = new Date(wmStr).getTime();
        const lagSec = Math.max(0, (Date.now() - wmMs) / 1000);
        document.getElementById("wm-lag-value").textContent = formatLagVi(lagSec);
    } else {
        document.getElementById("wm-time-clock").textContent = "--:--:--";
        document.getElementById("wm-time-date").textContent = "Chưa ghi nhận mốc W";
        document.getElementById("wm-lag-value").textContent = "--";
    }

    // Average reconciliation drift
    const driftEl = document.getElementById("wm-drift-value");
    const driftNote = document.getElementById("wm-drift-note");
    if (qCase === "case1_history") {
        driftEl.textContent = "0.0000";
        driftEl.style.color = "var(--up-green)";
        driftNote.textContent = "Dữ liệu lịch sử chuẩn tắc tuyệt đối";
    } else {
        const deltas = STATE.reconItems
            .map((r) => r.vwap_delta)
            .filter((v) => v !== null && v !== undefined && !Number.isNaN(Number(v)))
            .map(Number);
        if (deltas.length > 0) {
            const avgDelta = deltas.reduce((a, b) => a + b, 0) / deltas.length;
            driftEl.textContent = `${fmtNum(avgDelta, 4)} USDT`;
            driftEl.style.color = avgDelta < 0.001 ? "var(--up-green)" : "var(--text-primary)";
            const simSuffix = STATE.serverMode === "tidb_cloud" || !STATE.isLive ? " (mô phỏng minh họa)" : " (đối soát thực)";
            driftNote.textContent = `Trên ${deltas.length} cửa sổ${simSuffix}`;
        } else {
            driftEl.textContent = "Đang chờ chốt sổ";
            driftEl.style.color = "var(--provisional-amber)";
            driftNote.textContent = "Chưa có cửa sổ đối chiếu trong khung này";
        }
    }
}

/* ==================== MAIN PLOTLY CANDLESTICK CHART (WHITE THEME) ==================== */

function renderEmptyPlot(el, message, heightMarginB = 34) {
    if (!el) return;
    Plotly.react(
        el,
        [],
        {
            paper_bgcolor: "#FFFFFF",
            plot_bgcolor: "#FFFFFF",
            margin: { l: 20, r: 20, t: 20, b: heightMarginB },
            xaxis: { visible: false },
            yaxis: { visible: false },
            annotations: [
                {
                    xref: "paper",
                    yref: "paper",
                    x: 0.5,
                    y: 0.5,
                    text: message,
                    showarrow: false,
                    font: { family: "Inter, sans-serif", size: 13.5, color: "#94A3B8" }
                }
            ]
        },
        { responsive: true, displayModeBar: false }
    );
}

function renderMainCandlestickChart() {
    const rows = STATE.marketPayload?.data || [];
    const el = document.getElementById("main-candlestick-chart");
    if (!el) return;
    if (!rows.length) {
        const msg = (PAGE_MODE === "docker" && !STATE.isLive)
            ? "Hệ thống Lambda chưa bật — Không có dữ liệu biểu đồ"
            : "Đã kết nối máy chủ — Chưa có cây nến nào trong khung thời gian này";
        renderEmptyPlot(el, msg, 34);
        return;
    }

    const times = rows.map((r) => r.window_start);
    const opens = rows.map((r) => Number(r.open_price));
    const highs = rows.map((r) => Number(r.high_price));
    const lows = rows.map((r) => Number(r.low_price));
    const closes = rows.map((r) => Number(r.close_price));
    const vwaps = rows.map((r) => Number(r.vwap));
    const vols = rows.map((r) => Number(r.volume));
    const volColors = rows.map((r) =>
        Number(r.close_price) >= Number(r.open_price)
            ? "rgba(14, 203, 129, 0.55)"
            : "rgba(246, 70, 93, 0.55)"
    );

    const traces = [
        {
            type: "candlestick",
            name: "Nến 1 phút",
            x: times,
            open: opens,
            high: highs,
            low: lows,
            close: closes,
            increasing: { line: { color: "#0ECB81", width: 1.3 }, fillcolor: "#0ECB81" },
            decreasing: { line: { color: "#F6465D", width: 1.3 }, fillcolor: "#F6465D" },
            xaxis: "x",
            yaxis: "y"
        },
        {
            type: "bar",
            name: "Khối lượng",
            x: times,
            y: vols,
            marker: { color: volColors },
            xaxis: "x",
            yaxis: "y2",
            hovertemplate: "Khối lượng: %{y:,.2f}<extra></extra>"
        }
    ];

    if (STATE.showVwap) {
        traces.push({
            type: "scatter",
            mode: "lines",
            name: "VWAP",
            x: times,
            y: vwaps,
            line: { color: "#2563EB", width: 1.8 },
            xaxis: "x",
            yaxis: "y",
            hovertemplate: "VWAP: %{y:,.4f}<extra></extra>"
        });
    }

    if (STATE.showSpikes) {
        const spikeRows = rows.filter((r) => r.is_spike);
        if (spikeRows.length > 0) {
            traces.push({
                type: "scatter",
                mode: "markers",
                name: "Biến động mạnh",
                x: spikeRows.map((r) => r.window_start),
                y: spikeRows.map((r) => Number(r.high_price) * 1.0012),
                marker: {
                    symbol: "diamond",
                    size: 9,
                    color: "#F59E0B",
                    line: { color: "#B45309", width: 1 }
                },
                xaxis: "x",
                yaxis: "y",
                hovertemplate: "Điểm biến động mạnh<br>Đỉnh: %{y:,.2f}<extra></extra>"
            });
        }
    }

    const shapes = [];
    const annotations = [];
    const wmIso = STATE.marketPayload?.metadata?.watermark_used;
    if (STATE.showWatermark && wmIso && times.length > 1) {
        const wmTime = new Date(wmIso).getTime();
        const tStart = new Date(times[0]).getTime();
        const tEnd = new Date(times[times.length - 1]).getTime();

        if (wmTime >= tStart && wmTime <= tEnd) {
            shapes.push(
                {
                    type: "rect",
                    xref: "x",
                    yref: "paper",
                    x0: wmIso,
                    x1: times[times.length - 1],
                    y0: 0.26,
                    y1: 1.0,
                    fillcolor: "rgba(245, 158, 11, 0.06)",
                    line: { width: 0 }
                },
                {
                    type: "line",
                    xref: "x",
                    yref: "paper",
                    x0: wmIso,
                    x1: wmIso,
                    y0: 0,
                    y1: 1,
                    line: { color: "#D97706", width: 1.5, dash: "dash" }
                }
            );
            annotations.push({
                xref: "x",
                yref: "paper",
                x: wmIso,
                y: 0.99,
                text: "Mốc chốt sổ W",
                showarrow: false,
                xanchor: "left",
                xshift: 6,
                font: { size: 11, color: "#B45309", family: "Inter, sans-serif" },
                bgcolor: "rgba(254, 243, 199, 0.9)",
                borderpad: 3
            });
        }
    }

    const layout = {
        paper_bgcolor: "#FFFFFF",
        plot_bgcolor: "#FFFFFF",
        margin: { l: 18, r: 64, t: 10, b: 34 },
        font: { family: "Inter, sans-serif", size: 11.5, color: "#474D57" },
        showlegend: false,
        hovermode: "x unified",
        xaxis: {
            type: "date",
            rangeslider: { visible: false },
            gridcolor: "#F1F5F9",
            linecolor: "#E2E8F0",
            tickfont: { color: "#707A8A" }
        },
        yaxis: {
            domain: [0.27, 1.0],
            gridcolor: "#F1F5F9",
            linecolor: "#E2E8F0",
            side: "right",
            tickfont: { color: "#474D57" }
        },
        yaxis2: {
            domain: [0.0, 0.21],
            gridcolor: "#F1F5F9",
            linecolor: "#E2E8F0",
            side: "right",
            tickfont: { color: "#707A8A" }
        },
        shapes,
        annotations
    };

    Plotly.react(el, traces, layout, { responsive: true, displayModeBar: false });
}

/* ==================== TAB 1: RECONCILIATION ==================== */

const RECON_STATUS_VI = {
    MATCHED: { text: "Khớp tuyệt đối", cls: "badge-green" },
    RECONCILED_AND_HEALED: { text: "Đã hiệu chỉnh sai lệch", cls: "badge-blue" },
    PROVISIONAL_ONLY: { text: "Đang tạm tính", cls: "badge-amber" },
    BATCH_ONLY: { text: "Chỉ có dữ liệu chuẩn", cls: "badge-slate" }
};

function renderReconciliationTab() {
    const items = STATE.reconItems || [];
    const filterStatus = document.getElementById("recon-status-filter")?.value || "ALL";
    const searchQ = (document.getElementById("recon-search-input")?.value || "").trim().toLowerCase();

    const total = items.length;
    const reconciledItems = items.filter((r) => r.is_reconciled || r.reconciliation_status === "MATCHED" || r.reconciliation_status === "RECONCILED_AND_HEALED");
    const reconciledCount = reconciledItems.length;
    const coverage = total > 0 ? ((reconciledCount / total) * 100).toFixed(1) : "0.0";

    const validDeltas = items
        .map((r) => r.vwap_delta)
        .filter((v) => v !== null && v !== undefined && !Number.isNaN(Number(v)))
        .map((v) => Math.abs(Number(v)));

    const meanDelta = validDeltas.length ? fmtNum(validDeltas.reduce((a, b) => a + b, 0) / validDeltas.length, 4) : "--";
    const maxDelta = validDeltas.length ? fmtNum(Math.max(...validDeltas), 4) : "--";

    document.getElementById("recon-kpi-total").textContent = String(total);
    document.getElementById("recon-kpi-reconciled").textContent = String(reconciledCount);
    document.getElementById("recon-kpi-coverage").textContent = `Đạt ${coverage}% số cửa sổ trong khung`;
    document.getElementById("recon-kpi-mean").textContent = meanDelta;
    document.getElementById("recon-kpi-max").textContent = maxDelta;

    const filtered = items.filter((r) => {
        if (filterStatus !== "ALL" && r.reconciliation_status !== filterStatus) return false;
        if (searchQ && !String(r.window_start || "").toLowerCase().includes(searchQ)) return false;
        return true;
    });

    const tbody = document.getElementById("recon-table-body");
    if (!filtered.length) {
        tbody.innerHTML = `<tr><td colspan="9" class="text-center text-slate-400 py-6">Không có cửa sổ đối soát nào khớp với bộ lọc hiện tại.</td></tr>`;
    } else {
        tbody.innerHTML = filtered
            .slice(0, 120)
            .map((r) => {
                const st = RECON_STATUS_VI[r.reconciliation_status] || { text: r.reconciliation_status || "--", cls: "badge-slate" };
                return `<tr>
                    <td>${fmtTimeShort(r.window_start)}</td>
                    <td>${fmtTimeShort(r.window_end)}</td>
                    <td><span class="lh-badge ${st.cls}">${escHtml(st.text)}</span></td>
                    <td class="text-right">${r.batch_vwap != null ? fmtPrice(r.batch_vwap) : "--"}</td>
                    <td class="text-right">${r.speed_vwap != null ? fmtPrice(r.speed_vwap) : "--"}</td>
                    <td class="text-right">${r.vwap_delta != null ? fmtNum(r.vwap_delta, 4) : "--"}</td>
                    <td class="text-right">${r.batch_volume != null ? fmtNum(r.batch_volume, 3) : "--"}</td>
                    <td class="text-right">${r.speed_volume != null ? fmtNum(r.speed_volume, 3) : "--"}</td>
                    <td class="text-right">${r.volume_drift_pct != null ? fmtNum(r.volume_drift_pct, 3) + "%" : "--"}</td>
                </tr>`;
            })
            .join("");
    }

    // Render VWAP compare chart if tab is visible
    if (STATE.activeTab === "recon") {
        const chronological = items.slice().reverse();
        const chartEl = document.getElementById("recon-compare-chart");
        if (chartEl && !chronological.length) {
            renderEmptyPlot(
                chartEl,
                PAGE_MODE === "docker" && !STATE.isLive
                    ? "Hệ thống chưa bật — Chưa có đường VWAP đối chiếu"
                    : "Chưa có cửa sổ đối chiếu trong khung thời gian này",
                24
            );
        } else if (chartEl && chronological.length) {
            Plotly.react(
                chartEl,
                [
                    {
                        type: "scatter",
                        mode: "lines",
                        name: "VWAP Chuẩn (Batch)",
                        x: chronological.map((r) => r.window_start),
                        y: chronological.map((r) => r.batch_vwap),
                        line: { color: "#0ECB81", width: 2.2 }
                    },
                    {
                        type: "scatter",
                        mode: "lines",
                        name: "VWAP Tạm tính (Speed)",
                        x: chronological.map((r) => r.window_start),
                        y: chronological.map((r) => r.speed_vwap),
                        line: { color: "#F59E0B", width: 1.6, dash: "dot" }
                    }
                ],
                {
                    paper_bgcolor: "#FFFFFF",
                    plot_bgcolor: "#FFFFFF",
                    margin: { l: 18, r: 64, t: 10, b: 32 },
                    font: { family: "Inter, sans-serif", size: 11.5, color: "#474D57" },
                    legend: { orientation: "h", y: 1.14, x: 0 },
                    xaxis: { gridcolor: "#F1F5F9", linecolor: "#E2E8F0" },
                    yaxis: { gridcolor: "#F1F5F9", linecolor: "#E2E8F0", side: "right" }
                },
                { responsive: true, displayModeBar: false }
            );
        }
    }
}

/* ==================== TAB 2: BENCHMARK ==================== */

function renderBenchmarkTab() {
    const bm = STATE.benchmarks || window.OFFICIAL_BENCHMARKS;
    if (!bm) return;

    const setText = (id, text) => {
        const el = document.getElementById(id);
        if (el) el.textContent = text;
    };

    // Source indicator badge (live API from results/logs vs auto-exported static snapshot)
    const srcBadge = document.getElementById("bm-source-badge");
    if (srcBadge) {
        const isLiveLogs = STATE.benchmarks && STATE.benchmarks.source === "live_logs";
        srcBadge.textContent = isLiveLogs
            ? `Cập nhật tự động từ API (${fmtDateTimeUTC(bm.generated_at)})`
            : `Bản chụp đồng bộ từ results/logs (${bm.generated_at ? fmtDateTimeUTC(bm.generated_at) : "tĩnh"})`;
        srcBadge.className = `lh-badge ${isLiveLogs ? "badge-green" : "badge-blue"}`;
    }

    // Dynamic Overview KPI Cards (zero hard-coded HTML numbers!)
    const b1 = bm.bm1_latency || {};
    if (b1.case3_p50_ms != null) {
        setText("bm-kpi-lat-val", `${Number(b1.case3_p50_ms).toFixed(2)} ms`);
        setText(
            "bm-kpi-lat-note",
            `Trường hợp 3 (${Number(b1.case3_ratio || 0).toFixed(2)}× đọc 1 bảng, P95 ${Number(b1.case3_p95_ms || 0).toFixed(1)} ms) · Một phía: ${b1.single_side_delta_range || "--"}`
        );
    }

    const b2 = bm.bm2_reprocess || {};
    if (b2.real_btc_mape_pct != null) {
        setText("bm-kpi-bm2-val", `${Number(b2.real_btc_mape_pct).toFixed(4)}%`);
        setText(
            "bm-kpi-bm2-note",
            `Spark thật (${b2.real_btc_candles || 0} cửa sổ, MAE ${Number(b2.real_btc_mae || 0).toFixed(2)} USDT) · Mô phỏng: ${b2.sim_mape_range || "--"}`
        );
    }

    const b3 = bm.bm3_compaction || {};
    if (b3.warm_speedup != null) {
        setText("bm-kpi-bm3-val", `${Number(b3.warm_speedup).toFixed(2)}×`);
        setText(
            "bm-kpi-bm3-note",
            `${b3.series_before.length - 1} lượt đọc ấm · Giảm ${Number(b3.file_reduction_pct || 0).toFixed(1)}% số tệp (${b3.files_before} → ${b3.files_after}) trong ${Number(b3.compaction_duration_s || 0).toFixed(2)}s`
        );
        // BM3 detail KPI cards
        setText("bm3-kpi-files-val", `${b3.files_before} → ${b3.files_after} tệp`);
        setText("bm3-kpi-files-note", `Giảm ${Number(b3.file_reduction_pct || 0).toFixed(1)}% tệp phân mảnh (hòa vốn ~${b3.breakeven_reads || 0} lượt đọc)`);
        const hasSizes = b3.avg_mb_before != null && b3.avg_mb_after != null;
        setText("bm3-kpi-size-val", hasSizes ? `${b3.avg_mb_before.toFixed(2)} → ${b3.avg_mb_after.toFixed(2)} MB` : "Chưa đo");
        setText("bm3-kpi-size-note", hasSizes ? "Tối ưu cho đọc tuần tự" : "Đợt đo này không ghi dung lượng");
        setText(
            "bm3-files-caption",
            hasSizes
                ? "Mỗi ô là một tệp Parquet, diện tích ô tỉ lệ với dung lượng trung bình mỗi tệp (không phải dung lượng riêng của từng tệp)."
                : "Mỗi ô là một tệp Parquet. Các ô vẽ bằng nhau vì đợt đo này không ghi dung lượng."
        );
        // Mỗi ô = 1 tệp; cạnh ô theo căn bậc hai để diện tích tỉ lệ với MB trung bình (chưa đo MB thì ô bằng nhau)
        const pxPerSqrtMb = 48 / Math.sqrt(Math.max(b3.avg_mb_before, b3.avg_mb_after));
        ["before", "after"].forEach((phase) => {
            const count = b3[`files_${phase}`];
            const avgMb = b3[`avg_mb_${phase}`];
            const side = hasSizes ? (Math.sqrt(avgMb) * pxPerSqrtMb).toFixed(1) : 18;
            setText(
                `bm3-files-${phase}-label`,
                `${phase === "before" ? "Trước" : "Sau"}: ${count} tệp${hasSizes ? ` × ~${avgMb.toFixed(2)} MB = ${b3[`total_mb_${phase}`].toFixed(2)} MB` : ""}`
            );
            const grid = document.getElementById(`bm3-files-${phase}`);
            if (grid) grid.innerHTML = `<span style="width:${side}px;height:${side}px"></span>`.repeat(count);
        });
        setText("bm3-kpi-med-val", `${fmtNum(b3.warm_median_before_ms, 1)} → ${fmtNum(b3.warm_median_after_ms, 1)} ms`);
        setText("bm3-kpi-med-note", `Nhanh hơn ${Number(b3.warm_speedup).toFixed(2)} lần (trung bình ${b3.series_before.length} lượt: ${Number(b3.mean_speedup || 0).toFixed(2)}×)`);
        setText("bm3-kpi-std-val", `${fmtNum(b3.warm_stddev_before_ms, 1)} → ${fmtNum(b3.warm_stddev_after_ms, 1)} ms`);
        setText(
            "bm3-kpi-std-note",
            `Giảm ${Number(b3.warm_stddev_ratio || 0).toFixed(1)}× độ dao động (gồm lượt lạnh đầu: ${fmtNum(b3.stddev_before_ms, 1)} → ${fmtNum(b3.stddev_after_ms, 1)} ms, ${Number(b3.stddev_ratio || 0).toFixed(1)}×)`
        );
    }

    const b4 = bm.bm4_dq_gate || {};
    if (b4.median_throughput_rps != null) {
        setText("bm-kpi-dq-val", `${fmtNum(b4.median_throughput_rps, 0)} rec/s`);
        setText(
            "bm-kpi-dq-note",
            `7 luật tất định đạt đặc tả (FP=${b4.fp ?? 0}, FN=${b4.fn ?? 0} trên ${fmtNum(b4.total_records, 0)} bản ghi, TV ${Number(b4.median_duration_ms || 0).toFixed(2)} ms)`
        );
    }

    // Medallion Live Operations Summary Table
    // Số vận hành (Dagster gom tệp theo lịch), tách riêng với BM3 là số thực nghiệm
    const { latest_run: lastRun, latest_success: lastOk } = bm.iceberg_maintenance || {};
    const maintFailed = lastRun?.status === "FAILED";
    setText("maint-status", !lastRun ? "Chưa có lần chạy" : maintFailed ? "Thất bại" : "Thành công");
    const maintBadge = document.getElementById("maint-status");
    if (maintBadge) maintBadge.className = `lh-badge ${!lastRun ? "badge-blue" : maintFailed ? "badge-red" : "badge-green"}`;
    setText(
        "maint-summary",
        !lastRun
            ? "Chưa có lần gom tệp nào được ghi vào nhật ký."
            : `Chạy lúc ${fmtDateTimeUTC(lastRun.completed_at)} UTC.${maintFailed && lastOk ? ` Số bên dưới là của lần thành công gần nhất, lúc ${fmtDateTimeUTC(lastOk.completed_at)} UTC.` : ""}`
    );
    const beforeAfter = (a, b, digits, unit) =>
        a == null || b == null ? "--" : `${fmtNum(a, digits)} → ${fmtNum(b, digits)} ${unit}`;
    setText("maint-files", beforeAfter(lastOk?.files_before, lastOk?.files_after, 0, "tệp"));
    setText("maint-size", beforeAfter(lastOk?.total_mb_before, lastOk?.total_mb_after, 2, "MB"));
    setText("maint-duration", lastOk?.elapsed_s == null ? "--" : `${fmtNum(lastOk.elapsed_s, 1)} giây`);

    const med = bm.medallion_ops || {};
    if (med.total_runs > 0) {
        setText("medallion-latest-badge", med.latest_run_at ? `Lượt mới nhất: ${fmtDateTimeUTC(med.latest_run_at)}` : "");
        setText(
            "medallion-ops-summary",
            `Tổng ${med.total_runs} lượt (${med.committed_runs} COMMITTED, ${med.failed_runs} FAILED dừng an toàn) · ${med.watermark_published_runs} lần nâng mốc W · ${fmtNum(med.bronze_rows, 0)} bản ghi Bronze · ${fmtNum(med.clickhouse_rows, 0)} nến ClickHouse · Trung vị ${Number(med.median_duration_s || 0).toFixed(1)}s/lượt.`
        );
        const medBody = document.getElementById("medallion-day-table-body");
        if (medBody && Array.isArray(med.by_day)) {
            medBody.innerHTML = med.by_day
                .map(
                    (d) => `<tr>
                        <td class="font-semibold text-slate-800">${d.date}</td>
                        <td class="text-right">${d.total_runs} (<span class="text-emerald-700 font-semibold">${d.committed_runs}</span> / <span class="text-rose-600">${d.failed_runs}</span>)</td>
                        <td class="text-right font-semibold text-blue-600">${d.watermark_published_runs}</td>
                        <td class="text-right">${fmtNum(d.bronze_rows, 0)}</td>
                        <td class="text-right">${fmtNum(d.clickhouse_rows, 0)}</td>
                        <td class="text-right">${Number(d.median_duration_s || 0).toFixed(1)} s</td>
                    </tr>`
                )
                .join("");
        }
    }

    // Overview Chaos Table
    const chaosBody = document.getElementById("chaos-table-body");
    if (chaosBody && Array.isArray(bm.chaos_tests)) {
        chaosBody.innerHTML = bm.chaos_tests
            .map(
                (c) => `<tr>
                    <td class="font-semibold text-slate-800">${c.code}</td>
                    <td>
                        <div class="font-medium text-slate-800">${c.name}</div>
                        <div class="text-[11.5px] text-slate-500">${c.fault}</div>
                    </td>
                    <td class="text-amber-700">${c.pre_drift}</td>
                    <td class="text-emerald-700 font-medium">${c.post_drift}</td>
                    <td class="text-right lh-num">${(c.t_conv_s * 1000).toFixed(1)} ms</td>
                    <td><span class="lh-badge badge-green">${c.status}</span></td>
                </tr>`
            )
            .join("");
    }

    // BM1 Table & Chart
    setText("bm1-insight", b1.insight || "");
    const bm1Body = document.getElementById("bm1-table-body");
    if (bm1Body && Array.isArray(b1.scenarios)) {
        bm1Body.innerHTML = b1.scenarios
            .map(
                (s) => `<tr>
                    <td class="font-semibold">${s.query}</td>
                    <td class="text-slate-500">${s.range}</td>
                    <td class="text-right">${s.rows}</td>
                    <td class="text-right">${s.batch_only.p50.toFixed(2)}</td>
                    <td class="text-right">${s.speed_only.p50.toFixed(2)}</td>
                    <td class="text-right font-semibold text-blue-600">${s.lambda.p50.toFixed(2)}</td>
                    <td class="text-right">${s.lambda.p95.toFixed(2)}</td>
                </tr>`
            )
            .join("");
    }

    // BM2 Table (shows BOTH Real Spark and Simulated clearly)
    setText("bm2-insight", b2.insight || "");
    const bm2Body = document.getElementById("bm2-table-body");
    if (bm2Body && Array.isArray(b2.runs)) {
        bm2Body.innerHTML = b2.runs
            .map((r) => {
                const isReal = r.mode === "real_spark";
                return `<tr>
                    <td class="font-semibold">${r.symbol}</td>
                    <td class="text-slate-500">${r.window}</td>
                    <td class="text-right">${r.matched_candles}</td>
                    <td class="text-right"><span class="lh-badge badge-green">${Number(r.coverage_pct).toFixed(1)}%</span></td>
                    <td class="text-right">${Number(r.mae).toFixed(4)} USDT</td>
                    <td class="text-right">${Number(r.mape_pct).toFixed(4)}%</td>
                    <td class="text-right"><span class="lh-badge ${isReal ? "badge-green" : "badge-amber"}">${r.mode_label || (isReal ? "Spark thật" : "Mô phỏng")}</span></td>
                </tr>`;
            })
            .join("");
    }

    // BM3 Insight
    setText("bm3-insight", b3.insight || "");

    if (STATE.activeTab !== "bench") return;

    const basePlotLayout = {
        paper_bgcolor: "#FFFFFF",
        plot_bgcolor: "#FFFFFF",
        margin: { l: 48, r: 20, t: 16, b: 38 },
        font: { family: "Inter, sans-serif", size: 12, color: "#474D57" },
        legend: { orientation: "h", y: 1.14, x: 0 },
        xaxis: { gridcolor: "#F1F5F9", linecolor: "#E2E8F0" },
        yaxis: { gridcolor: "#F1F5F9", linecolor: "#E2E8F0" }
    };

    if (STATE.activeBenchSubtab === "hourly") {
        renderHourlyMonitorView(basePlotLayout);
    } else if (STATE.activeBenchSubtab === "bm1" && Array.isArray(b1.scenarios)) {
        const sc = b1.scenarios;
        Plotly.react(
            document.getElementById("bm1-chart"),
            [
                {
                    type: "bar",
                    name: "Chỉ luồng Lô (P50)",
                    x: sc.map((s) => s.query),
                    y: sc.map((s) => s.batch_only.p50),
                    marker: { color: "#0ECB81" }
                },
                {
                    type: "bar",
                    name: "Chỉ luồng Nhanh (P50)",
                    x: sc.map((s) => s.query),
                    y: sc.map((s) => s.speed_only.p50),
                    marker: { color: "#F59E0B" }
                },
                {
                    type: "bar",
                    name: "Kết hợp Lambda (P50)",
                    x: sc.map((s) => s.query),
                    y: sc.map((s) => s.lambda.p50),
                    marker: { color: "#2563EB" }
                }
            ],
            { ...basePlotLayout, barmode: "group", yaxis: { ...basePlotLayout.yaxis, title: "Thời gian phản hồi (ms)" } },
            { responsive: true, displayModeBar: false }
        );
    } else if (STATE.activeBenchSubtab === "bm2" && Array.isArray(b2.runs)) {
        const runs = b2.runs;
        Plotly.react(
            document.getElementById("bm2-chart"),
            [
                {
                    type: "bar",
                    name: "MAPE VWAP (%)",
                    x: runs.map((r) => `${r.symbol} (${r.mode_label || r.mode})`),
                    y: runs.map((r) => r.mape_pct),
                    marker: { color: runs.map((r) => (r.mode === "real_spark" ? "#0ECB81" : "#F59E0B")) }
                }
            ],
            { ...basePlotLayout, barmode: "group", yaxis: { ...basePlotLayout.yaxis, title: "Tỷ lệ sai lệch (%)" } },
            { responsive: true, displayModeBar: false }
        );
    } else if (STATE.activeBenchSubtab === "bm3" && Array.isArray(b3.series_before)) {
        const xRuns = b3.series_before.map((_, idx) => `Lần ${idx + 1}`);
        Plotly.react(
            document.getElementById("bm3-chart"),
            [
                {
                    type: "scatter",
                    mode: "lines+markers",
                    name: `Trước gộp tệp (${b3.files_before} tệp nhỏ)`,
                    x: xRuns,
                    y: b3.series_before,
                    line: { color: "#F6465D", width: 2 }
                },
                {
                    type: "scatter",
                    mode: "lines+markers",
                    name: `Sau gộp tệp (${b3.files_after} tệp tối ưu)`,
                    x: xRuns,
                    y: b3.series_after,
                    line: { color: "#0ECB81", width: 2.2 }
                }
            ],
            { ...basePlotLayout, yaxis: { ...basePlotLayout.yaxis, title: "Thời gian đọc (ms)" } },
            { responsive: true, displayModeBar: false }
        );
    }
}

function renderHourlyMonitorView(basePlotLayout) {
    const rawRuns = STATE.monitorRuns || [];
    const modeRuns = PAGE_MODE === "docker"
        ? (STATE.isLive ? rawRuns.filter((r) => r.source_mode === "local_lakehouse") : [])
        : rawRuns.filter((r) => r.source_mode !== "local_lakehouse");
    const runBtn = document.getElementById("btn-run-monitor-now");
    if (runBtn && !STATE.isRunningMonitor) {
        runBtn.disabled = (PAGE_MODE === "docker" && !STATE.isLive);
    }

    // Lọc bỏ các bản ghi của symbol không còn dữ liệu trên cụm hiện tại (vd ETHUSDT cũ có 60 phút thiếu & không đối soát)
    const activeSet = new Set(Array.isArray(STATE.availableSymbols) ? STATE.availableSymbols : []);
    const isValidRun = (r) => !(r.bm2_coverage_pct == null && Number(r.dq_missing_minutes || 0) >= 60);
    const filteredRuns = activeSet.size
        ? modeRuns.filter((r) => activeSet.has(r.symbol) || isValidRun(r))
        : modeRuns.filter(isValidRun);
    const allRuns = filteredRuns.length ? filteredRuns : modeRuns;

    // Luôn chọn ĐÚNG 1 cặp tiền cho KPI & biểu đồ xu hướng (tránh trộn 2 cặp gây đường răng cưa)
    let chartSymbol = STATE.symbol;
    let displayRuns = allRuns.filter((r) => r.symbol === chartSymbol);
    if (!displayRuns.length && allRuns.length) {
        const preferred = allRuns.find((r) => isValidRun(r)) || allRuns[0];
        chartSymbol = preferred.symbol;
        displayRuns = allRuns.filter((r) => r.symbol === chartSymbol);
    }
    const latest = displayRuns[0] || null;

    const dotEl = document.getElementById("hm-status-dot");
    const kpiStatus = document.getElementById("hm-kpi-status");
    const kpiSource = document.getElementById("hm-kpi-source");
    const kpiLat = document.getElementById("hm-kpi-latency");
    const kpiLatNote = document.getElementById("hm-kpi-latency-note");
    const kpiRecon = document.getElementById("hm-kpi-recon");
    const kpiReconNote = document.getElementById("hm-kpi-recon-note");
    const kpiDq = document.getElementById("hm-kpi-dq");
    const kpiDqNote = document.getElementById("hm-kpi-dq-note");

    if (!latest) {
        if (dotEl) dotEl.style.background = "#94A3B8";
        kpiStatus.textContent = "Chưa có lần đo";
        kpiSource.textContent = "Bấm 'Đo & Chẩn đoán ngay' để ghi mốc đầu tiên";
        kpiLat.textContent = "--";
        kpiRecon.textContent = "--";
        kpiDq.textContent = "--";
    } else {
        const st = String(latest.overall_status || "PASS").toUpperCase();
        if (st === "PASS") {
            dotEl.style.background = "var(--up-green)";
            kpiStatus.textContent = "ĐẠT CHUẨN";
            kpiStatus.style.color = "var(--up-green)";
        } else if (st === "WARN") {
            dotEl.style.background = "var(--provisional-amber)";
            kpiStatus.textContent = "CẢNH BÁO NHẸ";
            kpiStatus.style.color = "var(--provisional-amber)";
        } else {
            dotEl.style.background = "var(--down-red)";
            kpiStatus.textContent = "CẦN KIỂM TRA";
            kpiStatus.style.color = "var(--down-red)";
        }
        const modeLabel = latest.source_mode === "local_lakehouse" ? "Lambda đầy đủ (Docker)" : "Bản minh họa (Render)";
        kpiSource.textContent = `${latest.symbol || chartSymbol} · ${fmtDateTimeUTC(latest.measured_at)} · ${modeLabel}`;

        const h50 = latest.bm1_history_p50_ms != null ? `${Number(latest.bm1_history_p50_ms).toFixed(0)}` : "--";
        const r50 = latest.bm1_realtime_p50_ms != null ? `${Number(latest.bm1_realtime_p50_ms).toFixed(0)}` : "--";
        const m50 = latest.bm1_hybrid_p50_ms != null ? `${Number(latest.bm1_hybrid_p50_ms).toFixed(0)}` : "--";
        kpiLat.textContent = `${h50} / ${r50} / ${m50} ms`;
        kpiLatNote.textContent = `Lịch sử · Tức thời · Kết hợp (P95: ${latest.bm1_hybrid_p95_ms != null ? Number(latest.bm1_hybrid_p95_ms).toFixed(0) + " ms" : "--"})`;

        const cov = latest.bm2_coverage_pct != null ? `${Number(latest.bm2_coverage_pct).toFixed(1)}%` : "--";
        const dVwap = latest.bm2_mean_abs_vwap_delta != null ? fmtNum(latest.bm2_mean_abs_vwap_delta, 4) : "--";
        kpiRecon.textContent = `${cov} đã đối soát`;
        kpiReconNote.textContent = `|ΔVWAP| TB: ${dVwap} USDT · Lệch KL: ${latest.bm2_mean_volume_drift_pct != null ? Number(latest.bm2_mean_volume_drift_pct).toFixed(3) + "%" : "--"}`;

        const miss = Number(latest.dq_missing_minutes || 0);
        const inv = Number(latest.dq_invalid_candles || 0);
        const lagMin = latest.dq_watermark_lag_s != null ? `${Math.round(Number(latest.dq_watermark_lag_s) / 60)} phút` : "--";
        kpiDq.textContent = `${miss} phút thiếu · ${inv} nến lỗi`;
        kpiDq.style.color = (miss === 0 && inv === 0) ? "var(--up-green)" : "var(--provisional-amber)";
        kpiDqNote.textContent = `Trễ mốc W: ${lagMin} · ${latest.notes || "Ổn định"}`;
    }

    const tbody = document.getElementById("hm-table-body");
    if (!allRuns.length) {
        tbody.innerHTML = `<tr><td colspan="12" class="text-center text-slate-400 py-6">Chưa có lịch sử giám sát trong khung giờ này. Nhấn <strong>"⚡ Đo & Chẩn đoán ngay"</strong> ở góc trên để chạy phép đo thực tế đầu tiên!</td></tr>`;
    } else {
        tbody.innerHTML = allRuns
            .slice(0, 80)
            .map((r) => {
                const isDocker = r.source_mode === "local_lakehouse";
                const modeBadge = isDocker
                    ? `<span class="lh-badge badge-green">Lambda đầy đủ</span>`
                    : `<span class="lh-badge badge-blue">Minh họa Cloud</span>`;
                const st = String(r.overall_status || "PASS").toUpperCase();
                const safeNotes = escHtml(r.notes || "");
                const stBadge = st === "PASS"
                    ? `<span class="lh-badge badge-green" title="${safeNotes}">ĐẠT</span>`
                    : st === "WARN"
                        ? `<span class="lh-badge badge-amber" title="${safeNotes}">CẢNH BÁO</span>`
                        : `<span class="lh-badge badge-red" title="${safeNotes}">LỖI</span>`;

                return `<tr>
                    <td>${escHtml(fmtDateTimeUTC(r.measured_at))}</td>
                    <td>${modeBadge}</td>
                    <td class="font-semibold">${escHtml(r.symbol || "--")}</td>
                    <td class="text-right">${r.bm1_history_p50_ms != null ? Number(r.bm1_history_p50_ms).toFixed(1) + " ms" : "--"}</td>
                    <td class="text-right">${r.bm1_realtime_p50_ms != null ? Number(r.bm1_realtime_p50_ms).toFixed(1) + " ms" : "--"}</td>
                    <td class="text-right font-semibold text-blue-600">${r.bm1_hybrid_p50_ms != null ? Number(r.bm1_hybrid_p50_ms).toFixed(1) : "--"} / ${r.bm1_hybrid_p95_ms != null ? Number(r.bm1_hybrid_p95_ms).toFixed(1) + " ms" : "--"}</td>
                    <td class="text-right">${r.bm2_coverage_pct != null ? Number(r.bm2_coverage_pct).toFixed(1) + "%" : "--"}</td>
                    <td class="text-right">${r.bm2_mean_abs_vwap_delta != null ? fmtNum(r.bm2_mean_abs_vwap_delta, 4) : "--"}</td>
                    <td class="text-right">${r.dq_missing_minutes ?? 0}</td>
                    <td class="text-right">${r.dq_watermark_lag_s != null ? Math.round(Number(r.dq_watermark_lag_s) / 60) + "p" : "--"}</td>
                    <td class="text-right">${r.dq_invalid_candles ?? 0}</td>
                    <td>${stBadge}</td>
                </tr>`;
            })
            .join("");
    }

    // Vẽ biểu đồ xu hướng theo thứ tự thời gian tăng dần
    const series = displayRuns.slice().reverse();
    const latEl = document.getElementById("hm-latency-chart");
    const dqEl = document.getElementById("hm-dq-chart");
    if (latEl) {
        Plotly.react(
            latEl,
            [
                {
                    type: "scatter",
                    mode: "lines+markers",
                    name: "Lịch sử P50",
                    x: series.map((r) => r.measured_at),
                    y: series.map((r) => r.bm1_history_p50_ms),
                    line: { color: "#0ECB81", width: 2 }
                },
                {
                    type: "scatter",
                    mode: "lines+markers",
                    name: "Tức thời P50",
                    x: series.map((r) => r.measured_at),
                    y: series.map((r) => r.bm1_realtime_p50_ms),
                    line: { color: "#F59E0B", width: 2 }
                },
                {
                    type: "scatter",
                    mode: "lines+markers",
                    name: "Kết hợp P50",
                    x: series.map((r) => r.measured_at),
                    y: series.map((r) => r.bm1_hybrid_p50_ms),
                    line: { color: "#2563EB", width: 2.2 }
                }
            ],
            { ...basePlotLayout, margin: { l: 44, r: 20, t: 14, b: 32 }, yaxis: { ...basePlotLayout.yaxis, title: "ms" } },
            { responsive: true, displayModeBar: false }
        );
    }

    if (dqEl) {
        Plotly.react(
            dqEl,
            [
                {
                    type: "scatter",
                    mode: "lines+markers",
                    name: "Độ bao phủ đối soát (%)",
                    x: series.map((r) => r.measured_at),
                    y: series.map((r) => r.bm2_coverage_pct),
                    line: { color: "#0ECB81", width: 2.2 }
                },
                {
                    type: "bar",
                    name: "Trễ mốc W (phút)",
                    x: series.map((r) => r.measured_at),
                    y: series.map((r) => r.dq_watermark_lag_s != null ? Number(r.dq_watermark_lag_s) / 60.0 : 0),
                    marker: { color: "rgba(245, 158, 11, 0.45)" }
                }
            ],
            { ...basePlotLayout, margin: { l: 44, r: 20, t: 14, b: 32 } },
            { responsive: true, displayModeBar: false }
        );
    }
}

async function triggerMonitorRunNow() {
    if (STATE.isRunningMonitor) return;
    STATE.isRunningMonitor = true;
    const btn = document.getElementById("btn-run-monitor-now");
    const lbl = document.getElementById("btn-run-monitor-label");
    if (btn) btn.disabled = true;
    if (lbl) lbl.textContent = "Đang đo 3 kịch bản...";

    try {
        const base = STATE.apiBaseUrl.replace(/\/+$/, "");
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(), 60000);
        try {
            const res = await fetch(`${base}/api/monitor/run?runs=5`, {
                method: "POST",
                signal: controller.signal
            });
            if (res.ok) {
                const hist = await fetchJsonWithTimeout(`${base}/api/monitor/history?hours=${STATE.monitorHours}`, 8000).catch(() => null);
                if (Array.isArray(hist?.runs)) {
                    STATE.monitorRuns = hist.runs;
                }
            }
        } finally {
            clearTimeout(timer);
        }
    } catch (_) {
    } finally {
        STATE.isRunningMonitor = false;
        if (btn) btn.disabled = false;
        if (lbl) lbl.textContent = "Đo & Chẩn đoán ngay";
        renderBenchmarkTab();
    }
}

/* ==================== TAB 3: DATA QUALITY ==================== */

// Bo loc giao dien -> cac ma loi tuong ung (ma mau INVALID_* va ma dq_error that)
const DQ_FILTER_CODES = {
    INVALID_PRICE: ["INVALID_PRICE", "price_non_positive", "price_not_finite"],
    INVALID_QUANTITY: ["INVALID_QUANTITY", "quantity_non_positive", "quantity_not_finite"],
    INVALID_TRADE_ID: ["INVALID_TRADE_ID", "trade_id_negative"],
    MISSING_SYMBOL: ["MISSING_SYMBOL", "symbol_empty"]
};

function dqReasonCode(r) {
    return String(r.dq_error || r.reason || r.error_reason || "");
}

const DQ_REASON_VI = {
    price_non_positive: "Giá không hợp lệ (≤ 0)",
    price_not_finite: "Giá không hữu hạn (NaN/∞)",
    quantity_non_positive: "Khối lượng không hợp lệ (≤ 0)",
    quantity_not_finite: "Khối lượng không hữu hạn (NaN/∞)",
    trade_id_negative: "Mã giao dịch không hợp lệ",
    symbol_empty: "Thiếu thông tin cặp giao dịch",
    trade_time_non_positive: "Thời gian giao dịch không hợp lệ",
    INVALID_PRICE: "Giá không hợp lệ (≤ 0)",
    INVALID_QUANTITY: "Khối lượng không hợp lệ (≤ 0)",
    INVALID_TRADE_ID: "Mã giao dịch không hợp lệ",
    MISSING_SYMBOL: "Thiếu thông tin cặp giao dịch"
};

function renderDataQualityTab() {
    const items = STATE.quarantineItems || [];
    const reasonFilter = document.getElementById("dq-reason-filter")?.value || "ALL";

    const bannerDot = document.getElementById("dq-banner-dot");
    const bannerText = document.getElementById("dq-banner-text");
    const countBadge = document.getElementById("dq-count-badge");

    countBadge.textContent = `${items.length} bản ghi cách ly`;

    if (!STATE.isLive && PAGE_MODE === "docker") {
        bannerDot.style.background = "#94A3B8";
        bannerText.textContent = "Hệ thống chưa bật — Không có dữ liệu khu vực cách ly.";
        countBadge.textContent = "--";
        countBadge.className = "lh-badge badge-slate lh-num";
    } else if (STATE.isLive && items.length === 0) {
        bannerDot.style.background = "var(--up-green)";
        bannerText.textContent = "100% dữ liệu giao dịch hợp lệ — Không phát hiện bản ghi vi phạm nào trong khu vực cách ly.";
        countBadge.className = "lh-badge badge-green lh-num";
    } else if (STATE.isLive) {
        bannerDot.style.background = "var(--provisional-amber)";
        bannerText.textContent = `Đã tự động chặn và cách ly ${items.length} giao dịch bất thường, bảo vệ an toàn cho dữ liệu tổng hợp.`;
        countBadge.className = "lh-badge badge-amber lh-num";
    } else {
        bannerDot.style.background = "var(--provisional-amber)";
        bannerText.textContent = "Đang hiển thị danh sách mẫu các giao dịch lỗi bị chốt chặn chất lượng tự động tách riêng.";
        countBadge.className = "lh-badge badge-amber lh-num";
    }

    const filtered = items.filter((r) => {
        const code = dqReasonCode(r);
        if (reasonFilter !== "ALL" && !(DQ_FILTER_CODES[reasonFilter] || [reasonFilter]).some((c) => code.includes(c))) return false;
        return true;
    });

    const tbody = document.getElementById("dq-table-body");
    if (!filtered.length) {
        tbody.innerHTML = `<tr><td colspan="6" class="text-center text-slate-400 py-6">Không có bản ghi cách ly nào trong mục đã chọn.</td></tr>`;
    } else {
        tbody.innerHTML = filtered
            .map((r) => {
                const rawReason = dqReasonCode(r) || "Vi phạm quy tắc dữ liệu";
                const viReason = DQ_REASON_VI[rawReason] || rawReason;
                return `<tr>
                    <td>${fmtDateTimeUTC(r.quarantined_at || r.ingested_at)}</td>
                    <td class="font-semibold">${escHtml(r.symbol || "--")}</td>
                    <td>${escHtml(r.trade_id ?? "--")}</td>
                    <td class="text-right text-rose-600 font-medium">${escHtml(r.price ?? "--")}</td>
                    <td class="text-right">${escHtml(r.quantity ?? "--")}</td>
                    <td><span class="lh-badge badge-red">${escHtml(viReason)}</span></td>
                </tr>`;
            })
            .join("");
    }

    if (STATE.activeTab === "dq") {
        if (PAGE_MODE === "docker" && !STATE.isLive) {
            renderEmptyPlot(document.getElementById("dq-reason-chart"), "Hệ thống đang tắt", 16);
            renderEmptyPlot(document.getElementById("dq-symbol-chart"), "Hệ thống đang tắt", 16);
            return;
        }
        const byReason = {};
        const bySymbol = {};
        items.forEach((r) => {
            const rawReason = dqReasonCode(r) || "Khác";
            const label = DQ_REASON_VI[rawReason] || rawReason;
            byReason[label] = (byReason[label] || 0) + 1;
            const sym = String(r.symbol || "Khác");
            bySymbol[sym] = (bySymbol[sym] || 0) + 1;
        });

        Plotly.react(
            document.getElementById("dq-reason-chart"),
            [
                {
                    type: "pie",
                    hole: 0.55,
                    labels: Object.keys(byReason).length ? Object.keys(byReason) : ["Dữ liệu sạch"],
                    values: Object.keys(byReason).length ? Object.values(byReason) : [1],
                    marker: { colors: Object.keys(byReason).length ? ["#F6465D", "#F59E0B", "#2563EB", "#8B5CF6"] : ["#0ECB81"] }
                }
            ],
            {
                paper_bgcolor: "#FFFFFF",
                margin: { l: 16, r: 16, t: 12, b: 16 },
                font: { family: "Inter, sans-serif", size: 11.5, color: "#474D57" },
                showlegend: true
            },
            { responsive: true, displayModeBar: false }
        );

        Plotly.react(
            document.getElementById("dq-symbol-chart"),
            [
                {
                    type: "bar",
                    x: Object.keys(bySymbol),
                    y: Object.values(bySymbol),
                    marker: { color: "#2563EB" }
                }
            ],
            {
                paper_bgcolor: "#FFFFFF",
                plot_bgcolor: "#FFFFFF",
                margin: { l: 40, r: 16, t: 12, b: 32 },
                font: { family: "Inter, sans-serif", size: 11.5, color: "#474D57" },
                xaxis: { gridcolor: "#F1F5F9" },
                yaxis: { gridcolor: "#F1F5F9", dtick: 1 }
            },
            { responsive: true, displayModeBar: false }
        );
    }
}

/* ==================== TAB 4: SYSTEM STATUS ==================== */

const ALERT_LABELS_VI = {
    PRICE_SPIKE: "Đột biến giá",
    VOLUME_DRIFT: "Lệch khối lượng",
    STREAMING_LAG: "Trễ mốc chốt sổ",
    QUARANTINE_SPIKE: "Tăng bản ghi lỗi",
    SEQUENCE_GAP: "Thiếu chuỗi giao dịch"
};

function statusVisual(raw) {
    const s = String(raw || "").toLowerCase();
    if (["ok", "up", "healthy", "connected"].includes(s)) {
        return { text: "ĐANG HOẠT ĐỘNG", color: "var(--up-green)" };
    }
    if (["hibernating", "scale-to-zero"].includes(s)) {
        return { text: "NGỦ ĐÔNG (TIẾT KIỆM)", color: "var(--provisional-amber)" };
    }
    if (["degraded", "warning", "slow"].includes(s)) {
        return { text: "CẢNH BÁO CHẬM", color: "var(--provisional-amber)" };
    }
    if (s === "machine_off") {
        return { text: "CHƯA BẬT HỆ THỐNG", color: "#94A3B8" };
    }
    if (s === "not_deployed") {
        return { text: "KHÔNG TRIỂN KHAI", color: "#64748B" };
    }
    if (s === "unknown") {
        return { text: "CHƯA RÕ", color: "#64748B" };
    }
    return { text: "NGẮT KẾT NỐI", color: "var(--down-red)" };
}

function renderSystemTab() {
    const depList = STATE.systemStatus?.dependencies || [];
    const depMap = {};
    depList.forEach((d) => {
        depMap[String(d.name || "").toLowerCase()] = d.status;
    });

    const offDefault = PAGE_MODE === "docker" ? "machine_off" : "hibernating";
    const services = [
        { name: "Cổng Truy vấn (API)", role: "Hợp nhất kết quả tra cứu", st: STATE.isLive ? (STATE.systemStatus?.status || "ok") : offDefault },
        // Thieu trong /api/system/status thi la "unknown", khong tu gia dinh "ok"
        { name: "Kho Phân tích (ClickHouse)", role: "Lưu trữ nến chuẩn & tạm tính", st: depMap.clickhouse || (STATE.isLive ? "unknown" : offDefault) },
        { name: "Bộ nhớ Đệm (Redis)", role: "Phục vụ nến thời gian thực", st: depMap.redis || (STATE.isLive ? "unknown" : offDefault) },
        { name: "Luồng Sự kiện (Kafka)", role: "Tiếp nhận giao dịch trực tiếp", st: depMap.kafka || (STATE.isLive ? "unknown" : offDefault) },
        { name: "Đám mây TiDB Serverless", role: "Chuẩn hóa dữ liệu tự động co giãn", st: depMap.tidb || (STATE.isLive ? "not_deployed" : (PAGE_MODE === "docker" ? "not_deployed" : "scale-to-zero")) }
    ];

    document.getElementById("sys-services-grid").innerHTML = services
        .map((svc) => {
            const vis = statusVisual(svc.st);
            return `<div class="lh-cell">
                <div class="lh-cell-label">${svc.name}</div>
                <div class="flex items-center gap-2 my-0.5">
                    <span class="lh-dot" style="background:${vis.color};"></span>
                    <span class="font-bold text-[13px]" style="color:${vis.color};">${vis.text}</span>
                </div>
                <div class="lh-cell-note">${svc.role}</div>
            </div>`;
        })
        .join("");

    // Latest speed candle
    const candle = STATE.latestSpeed?.candle;
    const cacheBadge = document.getElementById("sys-cache-badge");
    if (candle) {
        cacheBadge.textContent = STATE.isLive ? "Đọc trực tiếp từ bộ nhớ đệm" : "Dữ liệu minh họa";
        cacheBadge.className = `lh-badge ${STATE.isLive ? "badge-green" : "badge-amber"}`;
        document.getElementById("sys-latest-symbol").textContent = candle.symbol || STATE.symbol;
        document.getElementById("sys-latest-close").textContent = `${fmtPrice(candle.close_price)} USDT`;
        document.getElementById("sys-latest-vwap").textContent = `${fmtPrice(candle.vwap)} USDT`;
        document.getElementById("sys-latest-trades").textContent = Number(candle.trade_count || 0).toLocaleString("en-US");
    } else {
        cacheBadge.textContent = PAGE_MODE === "docker" && !STATE.isLive ? "Chưa bật hệ thống" : "Chưa có dữ liệu";
        cacheBadge.className = "lh-badge badge-slate";
        ["sys-latest-symbol", "sys-latest-close", "sys-latest-vwap", "sys-latest-trades"].forEach((id) => {
            const el = document.getElementById(id);
            if (el) el.textContent = "--";
        });
    }

    // Alerts
    const alerts = STATE.alerts || [];
    document.getElementById("sys-alert-count").textContent = `${alerts.length} cảnh báo`;
    const alertsBody = document.getElementById("sys-alerts-body");
    if (!alerts.length) {
        alertsBody.innerHTML = `<tr><td colspan="5" class="text-center text-emerald-600 font-medium py-6">Hệ thống vận hành bình thường — Không có cảnh báo bất thường nào.</td></tr>`;
    } else {
        alertsBody.innerHTML = alerts
            .map((a) => {
                const sev = String(a.severity || "INFO").toUpperCase();
                const sevBadge = sev === "CRITICAL" ? "badge-red" : sev === "WARNING" ? "badge-amber" : "badge-blue";
                const sevVi = sev === "CRITICAL" ? "Nghiêm trọng" : sev === "WARNING" ? "Cảnh báo" : "Thông tin";
                const typeVi = ALERT_LABELS_VI[a.alert_type] || a.alert_type || "--";
                return `<tr>
                    <td class="lh-num">${fmtDateTimeUTC(a.timestamp)}</td>
                    <td><span class="lh-badge ${sevBadge}">${sevVi}</span></td>
                    <td class="font-medium">${escHtml(typeVi)}</td>
                    <td class="font-semibold">${escHtml(a.symbol || STATE.symbol)}</td>
                    <td class="whitespace-normal">${escHtml(a.message || "--")}</td>
                </tr>`;
            })
            .join("");
    }
}

/* ==================== TAB 5: PRICE SPIKES ==================== */

function renderSpikeTab() {
    const rows = (STATE.marketPayload?.data || []).filter((r) => r.is_spike);
    document.getElementById("spike-count-badge").textContent = `${rows.length} điểm biến động`;

    const tbody = document.getElementById("spike-table-body");
    if (!rows.length) {
        tbody.innerHTML = `<tr><td colspan="10" class="text-center text-slate-400 py-6">Không có cây nến biến động mạnh nào trong khung thời gian đang chọn.</td></tr>`;
        return;
    }

    tbody.innerHTML = rows
        .slice()
        .reverse()
        .map((r) => {
            const o = Number(r.open_price || 0);
            const c = Number(r.close_price || 0);
            const h = Number(r.high_price || 0);
            const l = Number(r.low_price || 0);
            const bodyPct = o > 0 ? (Math.abs(c - o) / o) * 100 : 0;
            const rangePct = l > 0 ? ((h - l) / l) * 100 : 0;
            const isUp = c >= o;
            return `<tr>
                <td>${fmtDateTimeUTC(r.window_start)}</td>
                <td class="text-right">${fmtPrice(o)}</td>
                <td class="text-right font-semibold" style="color:${isUp ? "var(--up-green)" : "var(--down-red)"};">${fmtPrice(c)}</td>
                <td class="text-right">${fmtPrice(h)}</td>
                <td class="text-right">${fmtPrice(l)}</td>
                <td class="text-right font-semibold">${bodyPct.toFixed(2)}%</td>
                <td><span class="lh-badge ${isUp ? "badge-green" : "badge-red"}">${isUp ? "▲ Tăng mạnh" : "▼ Giảm mạnh"}</span></td>
                <td class="text-right">${rangePct.toFixed(2)}%</td>
                <td class="text-right">${fmtNum(r.volume, 2)}</td>
                <td><span class="lh-badge ${r.is_final ? "badge-green" : "badge-amber"}">${r.is_final ? "Đã chốt sổ" : "Tạm tính"}</span></td>
            </tr>`;
        })
        .join("");
}

/* ==================== EVENT LISTENERS & INIT ==================== */

function closeAllDropdownMenus() {
    const statMenu = document.getElementById("stat-picker-menu");
    const statBtn = document.getElementById("stat-picker-btn");
    const tabMenu = document.getElementById("tab-picker-menu");
    const tabBtn = document.getElementById("tab-picker-btn");
    if (statMenu) statMenu.classList.add("hidden");
    if (statBtn) statBtn.setAttribute("aria-expanded", "false");
    if (tabMenu) tabMenu.classList.add("hidden");
    if (tabBtn) tabBtn.setAttribute("aria-expanded", "false");
}

function switchTab(tabId) {
    STATE.activeTab = tabId || "none";
    let chosenLabel = "Nhấn để chọn mục cần xem...";
    document.querySelectorAll(".lh-tab-btn").forEach((btn) => {
        const isMatch = btn.dataset.tab === STATE.activeTab;
        btn.classList.toggle("active", isMatch);
        if (isMatch) {
            chosenLabel = btn.dataset.tabLabel || btn.textContent.trim();
        }
    });
    const tabLabelEl = document.getElementById("tab-active-label");
    if (tabLabelEl) tabLabelEl.textContent = chosenLabel;

    document.querySelectorAll(".tab-panel").forEach((panel) => {
        panel.classList.toggle("hidden", STATE.activeTab === "none" || panel.id !== `tab-${STATE.activeTab}`);
    });
    closeAllDropdownMenus();

    if (STATE.activeTab === "recon") renderReconciliationTab();
    if (STATE.activeTab === "bench") renderBenchmarkTab();
    if (STATE.activeTab === "dq") renderDataQualityTab();
    if (STATE.activeTab === "system") renderSystemTab();
    if (STATE.activeTab === "spike") renderSpikeTab();
}

function updateAutoRefreshTimer() {
    if (STATE.refreshTimer) {
        clearInterval(STATE.refreshTimer);
        STATE.refreshTimer = null;
    }
    const box = document.getElementById("refresh-interval-box");
    if (STATE.autoRefresh) {
        box.classList.remove("hidden");
        STATE.refreshTimer = setInterval(() => {
            refreshDashboardData();
        }, STATE.refreshSeconds * 1000);
    } else {
        box.classList.add("hidden");
    }
}

function startUtcClock() {
    const tick = () => {
        const now = new Date().toISOString().slice(11, 19);
        const el = document.getElementById("chip-clock");
        if (el) el.textContent = `${now} UTC`;
    };
    tick();
    setInterval(tick, 1000);
}

document.addEventListener("DOMContentLoaded", () => {
    // Restore saved API URL
    const apiInput = document.getElementById("api-url-input");
    apiInput.value = STATE.apiBaseUrl;

    // Symbol select & quick pills
    const symSelect = document.getElementById("symbol-select");
    async function refreshAvailableSymbols() {
        if (PAGE_MODE !== "docker" || !STATE.isLive) return;
        const base = STATE.apiBaseUrl.replace(/\/+$/, "");
        const result = await fetchJsonWithTimeout(`${base}/api/market/symbols`, 5000).catch(() => null);
        const symbols = Array.isArray(result?.symbols) ? result.symbols : [];
        if (!symbols.length) return;
        // Danh sach khong doi thi khong dung lai nut (tranh dong dropdown dang mo)
        if ([...symSelect.options].map((o) => o.value).join(",") === symbols.join(",")) return;

        const names = { BTCUSDT: "Bitcoin", ETHUSDT: "Ethereum", SOLUSDT: "Solana", BNBUSDT: "BNB", XRPUSDT: "XRP", DOGEUSDT: "Dogecoin", ADAUSDT: "Cardano", AVAXUSDT: "Avalanche", LINKUSDT: "Chainlink", SUIUSDT: "Sui" };
        const available = new Set(symbols.map((s) => String(s).toUpperCase()));
        symSelect.replaceChildren(...symbols.map((symbol) => {
            const option = document.createElement("option");
            option.value = symbol;
            option.textContent = `${symbol} · ${names[symbol] || symbol.replace(/USDT$/, "")}`;
            return option;
        }));
        const quickCoins = document.getElementById("quick-coins");
        quickCoins.replaceChildren(...symbols.map((symbol) => {
            const button = document.createElement("button");
            button.type = "button";
            button.className = `lh-coin-pill${symbol === STATE.symbol ? " active" : ""}`;
            button.dataset.coin = symbol;
            button.textContent = symbol.replace(/USDT$/, "");
            button.addEventListener("click", () => {
                STATE.symbol = symbol;
                symSelect.value = symbol;
                quickCoins.querySelectorAll(".lh-coin-pill").forEach((item) => item.classList.toggle("active", item === button));
                refreshDashboardData();
            });
            return button;
        }));
        const symbolChanged = !available.has(STATE.symbol);
        if (symbolChanged) STATE.symbol = symbols[0];
        symSelect.value = STATE.symbol;
        quickCoins.querySelectorAll(".lh-coin-pill").forEach((button) => button.classList.toggle("active", button.dataset.coin === STATE.symbol));
        if (symbolChanged) refreshDashboardData();
    }
    symSelect.addEventListener("focus", refreshAvailableSymbols);
    document.addEventListener("lh:live", refreshAvailableSymbols);
    // Luc tai trang chua ket noi (isLive=false) nen ham thoat som; goi lai dinh ky de cap nhat khi da live
    refreshAvailableSymbols();
    setInterval(refreshAvailableSymbols, 15000);
    symSelect.addEventListener("change", () => {
        STATE.symbol = symSelect.value;
        document.querySelectorAll("#quick-coins .lh-coin-pill").forEach((b) => {
            b.classList.toggle("active", b.dataset.coin === STATE.symbol);
        });
        refreshDashboardData();
    });

    document.querySelectorAll("#quick-coins .lh-coin-pill").forEach((btn) => {
        btn.addEventListener("click", () => {
            STATE.symbol = btn.dataset.coin;
            symSelect.value = STATE.symbol;
            document.querySelectorAll("#quick-coins .lh-coin-pill").forEach((b) => {
                b.classList.toggle("active", b.dataset.coin === STATE.symbol);
            });
            refreshDashboardData();
        });
    });

    // Timeframe buttons
    document.querySelectorAll("#timeframe-group .lh-seg-btn").forEach((btn) => {
        btn.addEventListener("click", () => {
            STATE.minutes = Number(btn.dataset.minutes || 60);
            document.querySelectorAll("#timeframe-group .lh-seg-btn").forEach((b) => {
                b.classList.toggle("active", b === btn);
            });
            refreshDashboardData();
        });
    });

    // Query window mode
    document.getElementById("query-window-mode").addEventListener("change", (e) => {
        STATE.queryWindowMode = e.target.value;
        refreshDashboardData();
    });

    // Auto-route toggle & manual API URL
    const autoRouteEl = document.getElementById("auto-route-toggle");
    if (autoRouteEl) {
        autoRouteEl.checked = STATE.autoRoute;
        autoRouteEl.addEventListener("change", () => {
            STATE.autoRoute = autoRouteEl.checked;
            localStorage.setItem(STORAGE_AUTO_KEY, STATE.autoRoute ? "true" : "false");
            STATE.lastRouteDiscoveryMs = 0;
            refreshDashboardData();
        });
    }

    document.getElementById("btn-save-api").addEventListener("click", () => {
        const fallbackUrl = PAGE_MODE === "docker" ? "http://localhost:8000" : DEFAULT_RENDER_API_URL;
        const val = apiInput.value.trim() || fallbackUrl;
        STATE.apiBaseUrl = val;
        if (PAGE_MODE === "docker") {
            STATE.autoRoute = false;
            if (autoRouteEl) autoRouteEl.checked = false;
            localStorage.setItem(STORAGE_AUTO_KEY, "false");
        }
        localStorage.setItem(STORAGE_URL_KEY, val);
        refreshDashboardData();
    });

    // Hourly monitor controls
    const hmHoursEl = document.getElementById("hm-hours-select");
    if (hmHoursEl) {
        hmHoursEl.addEventListener("change", () => {
            STATE.monitorHours = Number(hmHoursEl.value || 48);
            refreshDashboardData();
        });
    }
    const runMonitorBtn = document.getElementById("btn-run-monitor-now");
    if (runMonitorBtn) {
        runMonitorBtn.addEventListener("click", triggerMonitorRunNow);
    }

    // Auto refresh controls
    const autoToggle = document.getElementById("auto-refresh-toggle");
    autoToggle.checked = STATE.autoRefresh;
    autoToggle.addEventListener("change", () => {
        STATE.autoRefresh = autoToggle.checked;
        updateAutoRefreshTimer();
    });

    const slider = document.getElementById("refresh-slider");
    slider.value = String(STATE.refreshSeconds);
    document.getElementById("refresh-sec-label").textContent = `${STATE.refreshSeconds} giây`;
    slider.addEventListener("input", () => {
        STATE.refreshSeconds = Number(slider.value || 10);
        document.getElementById("refresh-sec-label").textContent = `${STATE.refreshSeconds} giây`;
        if (STATE.autoRefresh) updateAutoRefreshTimer();
    });

    document.getElementById("btn-refresh-now").addEventListener("click", () => {
        refreshDashboardData();
    });

    // Chart overlay checkboxes
    document.getElementById("chk-show-vwap").addEventListener("change", (e) => {
        STATE.showVwap = e.target.checked;
        renderMainCandlestickChart();
    });
    document.getElementById("chk-show-spikes").addEventListener("change", (e) => {
        STATE.showSpikes = e.target.checked;
        renderMainCandlestickChart();
    });
    document.getElementById("chk-show-wm").addEventListener("change", (e) => {
        STATE.showWatermark = e.target.checked;
        renderMainCandlestickChart();
    });

    // Top Market Metric Dropdown Picker
    const statBtn = document.getElementById("stat-picker-btn");
    const statMenu = document.getElementById("stat-picker-menu");
    if (statBtn && statMenu) {
        statBtn.addEventListener("click", (e) => {
            e.stopPropagation();
            const willOpen = statMenu.classList.contains("hidden");
            closeAllDropdownMenus();
            if (willOpen) {
                statMenu.classList.remove("hidden");
                statBtn.setAttribute("aria-expanded", "true");
            }
        });
        statMenu.querySelectorAll("[data-stat-id]").forEach((item) => {
            item.addEventListener("click", (e) => {
                e.stopPropagation();
                STATE.activeStatId = item.dataset.statId;
                STATE.activeStatLabel = item.dataset.statLabel || "Giá bình quân (VWAP)";
                STATE.activeStatColor = item.dataset.statColor || "var(--text-primary)";
                statMenu.querySelectorAll("[data-stat-id]").forEach((el) => {
                    el.classList.toggle("active", el === item);
                });
                syncActiveTickerStat();
                closeAllDropdownMenus();
            });
        });
    }

    // Bottom Detail Section Dropdown Picker
    const tabPickerBtn = document.getElementById("tab-picker-btn");
    const tabPickerMenu = document.getElementById("tab-picker-menu");
    if (tabPickerBtn && tabPickerMenu) {
        tabPickerBtn.addEventListener("click", (e) => {
            e.stopPropagation();
            const willOpen = tabPickerMenu.classList.contains("hidden");
            closeAllDropdownMenus();
            if (willOpen) {
                tabPickerMenu.classList.remove("hidden");
                tabPickerBtn.setAttribute("aria-expanded", "true");
            }
        });
    }

    document.querySelectorAll(".lh-tab-btn").forEach((btn) => {
        btn.addEventListener("click", (e) => {
            e.stopPropagation();
            switchTab(btn.dataset.tab);
        });
    });

    // Close dropdown menus when clicking outside or pressing Escape
    document.addEventListener("click", () => closeAllDropdownMenus());
    document.addEventListener("keydown", (e) => {
        if (e.key === "Escape") closeAllDropdownMenus();
    });

    // Benchmark Sub-tabs
    document.querySelectorAll("#bench-subnav .lh-subpill").forEach((btn) => {
        btn.addEventListener("click", () => {
            STATE.activeBenchSubtab = btn.dataset.bm;
            document.querySelectorAll("#bench-subnav .lh-subpill").forEach((b) => {
                b.classList.toggle("active", b === btn);
            });
            document.querySelectorAll(".bm-subview").forEach((view) => {
                view.classList.toggle("hidden", view.id !== `bm-view-${STATE.activeBenchSubtab}`);
            });
            renderBenchmarkTab();
        });
    });

    // Filters
    document.getElementById("recon-status-filter").addEventListener("change", renderReconciliationTab);
    document.getElementById("recon-search-input").addEventListener("input", renderReconciliationTab);
    document.getElementById("dq-reason-filter").addEventListener("change", renderDataQualityTab);

    // Start live clock, auto-refresh timer & initial fetch
    startUtcClock();
    updateAutoRefreshTimer();
    refreshDashboardData();
});
