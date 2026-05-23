//! BTC 15-min UP/DOWN 套利机器人 - Web 界面版（模块化版本）
//!
//! 运行方式:
//! 1. 创建 .env 文件（复制 .env.example）并填入你的凭据
//! 2. cargo run --example arb_web_server --features "gamma,ws,rtds,data,clob,heartbeats"
//! 3. 打开浏览器访问 http://localhost:3000
//!
//! 日志控制（可选）:
//! RUST_LOG=info cargo run --example arb_web_server --features "gamma,ws,rtds,data,clob,heartbeats"
//! RUST_LOG=debug 显示更详细的调试信息
//!
//! 日志写入文件（生产环境）:
//! LOG_FILE=arb.log RUST_LOG=info cargo run --example arb_web_server --features "gamma,ws,rtds,data,clob,heartbeats"

use std::collections::HashMap;
use std::fs::File;
use std::sync::Arc;

use anyhow::Context as _;
use axum::{
    Router,
    routing::{get, post},
};
use tokio::sync::{RwLock, broadcast};
use tracing_subscriber::{EnvFilter, fmt, layer::SubscriberExt, util::SubscriberInitExt};

// 导入策略模块
mod arb_strategy;

use arb_strategy::config::{
    TrendStrategyConfig, load_5m_config, load_5m_reverse_config, load_5m_stats, load_5m_trades,
    load_reverse_config, load_stats, load_trades,
};
use arb_strategy::state::AppState;
use arb_strategy::utils::{get_current_5min_window_timestamp, get_current_15min_window_timestamp};

// 监控模块
use arb_strategy::monitor::{
    start_5min_orderbook_monitor, start_orderbook_monitor, start_price_monitor,
    start_user_channel_monitor,
};

// 策略模块
use arb_strategy::strategy::start_trend_strategy_monitor;
use arb_strategy::strategy_5m::start_5min_strategy_monitor;

// API 模块
use arb_strategy::api::{
    api_delete_5m_paper_trades,
    api_delete_5m_selected_trades,
    api_delete_paper_trades,
    api_delete_selected_trades,
    api_disable_5m_reverse_tokens,
    api_disable_5m_tokens,
    api_disable_reverse_tokens,
    api_disable_tokens,
    api_get_5m_disabled_tokens,
    // 5 分钟 API
    api_get_5m_markets,
    api_get_5m_reverse_config,
    api_get_5m_reverse_disabled_tokens,
    api_get_5m_strategy_stats,
    api_get_5m_trend_config,
    api_get_5m_trend_trades,
    api_get_disabled_tokens,
    api_get_markets,
    api_get_proxy,
    // 15 分钟反转 API
    api_get_reverse_config,
    api_get_reverse_disabled_tokens,
    api_get_strategy_stats,
    api_get_trend_config,
    api_get_trend_trades,
    api_manual_trade,
    api_manual_trade_5m,
    api_manual_trade_5m_reverse,
    api_manual_trade_reverse,
    api_refresh_5m_markets,
    api_refresh_markets,
    api_reset_5m_trend_trades,
    api_reset_trend_trades,
    api_set_proxy,
    api_ss_get_config,
    api_ss_install,
    api_ss_set_config,
    api_ss_start,
    // SS 管理
    api_ss_status,
    api_ss_stop,
    api_telegram_test,
    api_update_5m_reverse_config,
    api_update_5m_trend_config,
    api_update_reverse_config,
    api_update_trend_config,
    index_html,
    trades_html,
    ws_orderbook,
    ws_orderbook_5m,
};

// 钱包模块
use arb_strategy::wallet::{
    api_diagnose_positions, api_fix_trades, api_get_all_positions, api_get_redeemable,
    api_get_wallet, api_get_ws_status, api_import_chain_history, api_reconnect_ws, api_redeem_all,
    api_sell_all, auto_sync_chain_history,
};

// 授权模块
use arb_strategy::approval::{api_check_approvals, api_execute_approvals};
use arb_strategy::funding::{api_get_funding_info, api_unwrap_pusd, api_wrap_usdce};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _install_result = rustls::crypto::ring::default_provider().install_default();

    // 初始化 tracing 日志系统
    // 可通过 RUST_LOG 环境变量控制日志级别
    // 可通过 LOG_FILE 环境变量指定日志文件路径
    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));

    if let Ok(log_path) = std::env::var("LOG_FILE") {
        // 同时输出到控制台和文件
        match File::create(&log_path) {
            Ok(file) => {
                let file_layer = fmt::layer()
                    .with_writer(file)
                    .with_ansi(false) // 文件中不使用 ANSI 颜色
                    .with_target(true);

                let console_layer = fmt::layer().with_target(false).with_thread_ids(false);

                tracing_subscriber::registry()
                    .with(env_filter)
                    .with(file_layer)
                    .with(console_layer)
                    .init();

                println!("📝 日志同时输出到控制台和文件: {}", log_path);
            }
            Err(e) => {
                // 文件创建失败，只输出到控制台
                tracing_subscriber::registry()
                    .with(env_filter)
                    .with(fmt::layer().with_target(false).with_thread_ids(false))
                    .init();

                eprintln!("⚠️ 无法创建日志文件 {}: {}", log_path, e);
            }
        }
    } else {
        // 只输出到控制台
        tracing_subscriber::registry()
            .with(env_filter)
            .with(fmt::layer().with_target(false).with_thread_ids(false))
            .init();
    }

    println!("🚀 启动套利机器人 Web 服务器（重构版）...");

    // 从 .env 文件加载环境变量
    match dotenvy::dotenv() {
        Ok(path) => println!("✅ 已加载配置: {}", path.display()),
        Err(_) => println!("ℹ️  未找到 .env 文件，将使用环境变量"),
    }

    // 初始化代理设置（从文件或环境变量加载）
    arb_strategy::clob_client::init_proxy();

    // 检查环境变量（仅警告，不阻止启动）
    if std::env::var("PRIVATE_KEY").is_err() {
        println!("⚠️  未设置 PRIVATE_KEY，实盘交易将不可用");
    }
    if std::env::var("DEPOSIT_WALLET_ADDRESS").is_err() && std::env::var("FUNDER_ADDRESS").is_err()
    {
        println!("ℹ️  未设置 DEPOSIT_WALLET_ADDRESS/FUNDER_ADDRESS，将使用 EOA 签名模式");
    }

    let port = std::env::var("PORT").unwrap_or_else(|_| "3000".to_owned());
    let bind_addr = format!("0.0.0.0:{port}");
    let listener = tokio::net::TcpListener::bind(&bind_addr)
        .await
        .with_context(|| format!("无法绑定端口 {bind_addr}，请设置 PORT 换一个端口"))?;

    // 启动时不要阻塞在外部网络请求上（可能被 Cloudflare/网络延迟卡住）
    // 市场数据会由后台订单簿监控模块持续刷新
    println!("📊 启动中：市场数据将由后台模块异步加载/刷新...");
    let markets = HashMap::new();

    // 初始 PTB 由 Chainlink 价格监控模块在窗口开始时写入（每窗口首价）
    let initial_ptb: HashMap<String, f64> = HashMap::new();

    // 创建广播通道
    let (orderbook_tx, _) = broadcast::channel(1000);
    let (price_tx, _) = broadcast::channel(100);
    let (trend_trade_tx, _) = broadcast::channel(100);
    let (log_tx, _) = broadcast::channel(200);
    let (gap_status_tx, _) = broadcast::channel(100);
    let (trade_event_tx, _) = broadcast::channel(500);

    // 从文件加载策略配置（持久化）
    let saved_config = TrendStrategyConfig::load_from_file();
    // 加载历史交易记录
    let saved_trades = load_trades();
    // 加载统计数据
    let saved_stats = load_stats();

    // 初始化 Telegram 通知
    arb_strategy::telegram::update_config(
        saved_config.telegram_enabled,
        saved_config.telegram_bot_token.clone(),
        saved_config.telegram_chat_id.clone(),
    );

    // 加载 5 分钟策略配置和数据
    let saved_5m_config = load_5m_config();
    let saved_5m_trades = load_5m_trades();
    let saved_5m_stats = load_5m_stats();
    let saved_reverse_config = load_reverse_config();
    let saved_5m_reverse_config = load_5m_reverse_config();

    let (orderbook_5m_tx, _) = broadcast::channel(1000);
    let (trend_trade_5m_tx, _) = broadcast::channel(100);

    let state = Arc::new(AppState {
        markets: RwLock::new(markets),
        trend_config: RwLock::new(saved_config),
        reverse_config: RwLock::new(saved_reverse_config),
        orderbook_tx,
        price_tx,
        trend_trade_tx,
        log_tx,
        gap_status_tx,
        trade_event_tx,
        price_to_beat: RwLock::new(initial_ptb),
        current_prices: RwLock::new(HashMap::new()),
        current_window: RwLock::new(get_current_15min_window_timestamp()),
        wallet_address: RwLock::new(None),
        trend_trades: RwLock::new(saved_trades),
        strategy_stats: RwLock::new(saved_stats),
        latest_orderbook: RwLock::new(HashMap::new()),
        ws_last_update: std::sync::atomic::AtomicI64::new(chrono::Utc::now().timestamp_millis()),
        ws_reconnect_requested: std::sync::atomic::AtomicBool::new(false),
        stop_loss_confirmations: RwLock::new(HashMap::new()),
        order_status_cache: dashmap::DashMap::new(),
        positions_cache: dashmap::DashMap::new(),
        positions_last_sync: std::sync::atomic::AtomicI64::new(0),
        // 5 分钟策略
        markets_5m: RwLock::new(HashMap::new()),
        trend_config_5m: RwLock::new(saved_5m_config),
        reverse_config_5m: RwLock::new(saved_5m_reverse_config),
        orderbook_5m_tx,
        trend_trade_5m_tx,
        price_to_beat_5m: RwLock::new(HashMap::new()),
        current_window_5m: RwLock::new(get_current_5min_window_timestamp()),
        trend_trades_5m: RwLock::new(saved_5m_trades),
        strategy_stats_5m: RwLock::new(saved_5m_stats),
        latest_orderbook_5m: RwLock::new(HashMap::new()),
        stop_loss_confirmations_5m: RwLock::new(HashMap::new()),
        price_history: RwLock::new(HashMap::new()),
        all_positions_cache: RwLock::new(Vec::new()),
        all_positions_cache_ts: std::sync::atomic::AtomicI64::new(0),
    });

    // 启动订单簿监控
    let monitor_state = state.clone();
    tokio::spawn(async move {
        start_orderbook_monitor(monitor_state).await;
    });

    // 启动价格监控
    let price_state = state.clone();
    tokio::spawn(async move {
        start_price_monitor(price_state).await;
    });

    // 启动趋势策略监控
    let trend_state = state.clone();
    tokio::spawn(async move {
        start_trend_strategy_monitor(trend_state).await;
    });

    // 启动 5 分钟订单簿监控
    let monitor_5m_state = state.clone();
    tokio::spawn(async move {
        start_5min_orderbook_monitor(monitor_5m_state).await;
    });

    // 启动 5 分钟趋势策略监控
    let trend_5m_state = state.clone();
    tokio::spawn(async move {
        start_5min_strategy_monitor(trend_5m_state).await;
    });

    // 启动用户频道监控（实时订单状态更新）
    let user_channel_state = state.clone();
    tokio::spawn(async move {
        start_user_channel_monitor(user_channel_state).await;
    });

    // CLOB v2 SDK 在认证交易客户端时会自动启动 heartbeat（heartbeats feature）。

    // 🆕 启动时自动同步链上历史数据（等待 10 秒后执行）
    let sync_state = state.clone();
    tokio::spawn(async move {
        auto_sync_chain_history(sync_state).await;
    });

    // 后台持仓缓存刷新（每 30 秒从 Data API 拉取一次，API 请求瞬间返回）
    let pos_state = state.clone();
    tokio::spawn(async move {
        use crate::arb_strategy::wallet::refresh_positions_cache;
        // 启动后立即刷新一次
        refresh_positions_cache(&pos_state).await;
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(15)).await;
            refresh_positions_cache(&pos_state).await;
        }
    });

    // 路由
    let app = Router::new()
        .route("/", get(index_html))
        .route("/trades", get(trades_html)) // 交易记录页面
        .route("/api/markets", get(api_get_markets))
        .route("/api/markets/refresh", post(api_refresh_markets))
        // 钱包 API
        .route("/api/wallet", get(api_get_wallet))
        .route("/api/wallet/funding", get(api_get_funding_info))
        .route("/api/wallet/wrap-usdce", post(api_wrap_usdce))
        .route("/api/wallet/unwrap-pusd", post(api_unwrap_pusd))
        .route("/api/positions/redeemable", get(api_get_redeemable))
        .route("/api/positions/all", get(api_get_all_positions))
        .route("/api/redeem", post(api_redeem_all))
        .route("/api/sell-all", post(api_sell_all))
        .route("/api/diagnose", get(api_diagnose_positions))
        .route("/api/trend/fix", post(api_fix_trades))
        .route("/api/trend/import-chain", post(api_import_chain_history))
        // WebSocket 状态
        .route("/api/ws/status", get(api_get_ws_status))
        .route("/api/ws/reconnect", post(api_reconnect_ws))
        .route("/api/approvals", get(api_check_approvals))
        .route("/api/approvals/execute", post(api_execute_approvals))
        // 趋势策略 API
        .route(
            "/api/trend/config",
            get(api_get_trend_config).post(api_update_trend_config),
        )
        .route("/api/trend/trades", get(api_get_trend_trades))
        .route("/api/trend/stats", get(api_get_strategy_stats))
        .route("/api/trend/reset", post(api_reset_trend_trades))
        .route("/api/trend/delete-paper", post(api_delete_paper_trades))
        .route(
            "/api/trend/delete-selected",
            post(api_delete_selected_trades),
        )
        .route(
            "/api/reverse/config",
            get(api_get_reverse_config).post(api_update_reverse_config),
        )
        .route(
            "/api/reverse/tokens/disabled",
            get(api_get_reverse_disabled_tokens),
        )
        .route(
            "/api/reverse/tokens/disable",
            post(api_disable_reverse_tokens),
        )
        .route("/api/reverse/manual-trade", post(api_manual_trade_reverse))
        .route("/api/telegram/test", post(api_telegram_test))
        .route("/api/proxy", get(api_get_proxy).post(api_set_proxy))
        // Shadowsocks 管理
        .route("/api/ss/status", get(api_ss_status))
        .route("/api/ss/install", post(api_ss_install))
        .route("/api/ss/start", post(api_ss_start))
        .route("/api/ss/stop", post(api_ss_stop))
        .route(
            "/api/ss/config",
            get(api_ss_get_config).post(api_ss_set_config),
        )
        .route("/api/tokens/disabled", get(api_get_disabled_tokens))
        .route("/api/tokens/disable", post(api_disable_tokens))
        .route("/api/manual-trade", post(api_manual_trade))
        // 5 分钟策略 API
        .route("/api/5m/markets", get(api_get_5m_markets))
        .route("/api/5m/markets/refresh", post(api_refresh_5m_markets))
        .route(
            "/api/5m/trend/config",
            get(api_get_5m_trend_config).post(api_update_5m_trend_config),
        )
        .route("/api/5m/trend/trades", get(api_get_5m_trend_trades))
        .route("/api/5m/trend/stats", get(api_get_5m_strategy_stats))
        .route("/api/5m/trend/reset", post(api_reset_5m_trend_trades))
        .route(
            "/api/5m/trend/delete-paper",
            post(api_delete_5m_paper_trades),
        )
        .route(
            "/api/5m/trend/delete-selected",
            post(api_delete_5m_selected_trades),
        )
        .route("/api/5m/tokens/disabled", get(api_get_5m_disabled_tokens))
        .route("/api/5m/tokens/disable", post(api_disable_5m_tokens))
        .route("/api/5m/manual-trade", post(api_manual_trade_5m))
        .route(
            "/api/5m/reverse/config",
            get(api_get_5m_reverse_config).post(api_update_5m_reverse_config),
        )
        .route(
            "/api/5m/reverse/tokens/disabled",
            get(api_get_5m_reverse_disabled_tokens),
        )
        .route(
            "/api/5m/reverse/tokens/disable",
            post(api_disable_5m_reverse_tokens),
        )
        .route(
            "/api/5m/reverse/manual-trade",
            post(api_manual_trade_5m_reverse),
        )
        .route("/api/5m/wallet", get(api_get_wallet))
        .route("/api/5m/wallet/funding", get(api_get_funding_info))
        .route("/api/5m/wallet/wrap-usdce", post(api_wrap_usdce))
        .route("/api/5m/wallet/unwrap-pusd", post(api_unwrap_pusd))
        .route("/api/5m/ws/status", get(api_get_ws_status))
        .route("/api/5m/ws/reconnect", post(api_reconnect_ws))
        // WebSocket
        .route("/ws/orderbook", get(ws_orderbook))
        .route("/ws/orderbook_5m", get(ws_orderbook_5m))
        .with_state(state);

    println!("\n🌐 服务器运行在 http://localhost:{port}");
    println!("📱 打开浏览器访问界面\n");

    axum::serve(listener, app)
        .await
        .context("Web 服务器异常退出")?;

    Ok(())
}

#[cfg(test)]
mod frontend_tests {
    const APPROVAL_RS: &str = include_str!("arb_strategy/approval.rs");
    const CLOB_CLIENT_RS: &str = include_str!("arb_strategy/clob_client.rs");
    const FRONTEND_HTML: &str = include_str!("arb_strategy/html/frontend.html");
    const TRADES_HTML: &str = include_str!("arb_strategy/html/trades.html");
    const WALLET_RS: &str = include_str!("arb_strategy/wallet.rs");

    fn slice_from_source<'a>(source: &'a str, marker: &str, len: usize) -> &'a str {
        let start = source
            .find(marker)
            .unwrap_or_else(|| panic!("missing marker: {marker}"));
        let requested_end = (start + len).min(source.len());
        let end = source
            .char_indices()
            .map(|(idx, _)| idx)
            .take_while(|idx| *idx <= requested_end)
            .last()
            .unwrap_or(source.len());
        &source[start..end]
    }

    fn slice_from(marker: &str, len: usize) -> &str {
        slice_from_source(FRONTEND_HTML, marker, len)
    }

    fn slice_from_trades(marker: &str, len: usize) -> &str {
        slice_from_source(TRADES_HTML, marker, len)
    }

    #[test]
    fn wrap_usdce_uses_in_app_confirm_and_toasts() {
        let wrap_fn = slice_from("async function wrapUsdce", 1800);

        assert!(wrap_fn.contains("await showConfirm("));
        assert!(!wrap_fn.contains("confirm("));
        assert!(!wrap_fn.contains("alert("));
        assert!(wrap_fn.contains("showToast("));
    }

    #[test]
    fn wallet_api_only_note_uses_muted_copy_not_warning_yellow() {
        let wallet_render = slice_from("const fundingNote = wallet.funding_note", 1100);

        assert!(wallet_render.contains("wallet-muted-note"));
        assert!(!wallet_render.contains("color: var(--yellow)"));
    }

    #[test]
    fn wallet_shows_order_executor_row() {
        let wallet_render = slice_from("const executorLabel", 2200);

        assert!(wallet_render.contains("下单入口"));
        assert!(wallet_render.contains("wallet-executor-tag"));
        assert!(wallet_render.contains("wallet.order_executor"));
    }

    #[test]
    fn funding_max_buttons_only_fill_inputs() {
        let funding_render = slice_from("async function loadFunding", 3200);

        assert!(funding_render.contains("fillFundingAmount('wrapUsdceAmount'"));
        assert!(funding_render.contains("fillFundingAmount('unwrapPusdAmount'"));
        assert!(!funding_render.contains("wrapUsdce(true"));
        assert!(!funding_render.contains("unwrapPusd(true"));
    }

    #[test]
    fn funding_tools_include_unwrap_with_modal_flow() {
        let funding_render = slice_from("async function loadFunding", 2600);
        let unwrap_fn = slice_from("async function unwrapPusd", 1800);

        assert!(funding_render.contains("id=\"unwrapPusdAmount\""));
        assert!(funding_render.contains("Unwrap"));
        assert!(unwrap_fn.contains("await showConfirm("));
        assert!(unwrap_fn.contains("/wallet/unwrap-pusd"));
        assert!(!unwrap_fn.contains("confirm("));
        assert!(!unwrap_fn.contains("alert("));
    }

    #[test]
    fn funding_actions_use_global_wallet_routes_for_embedded_modes() {
        let funding_fn = slice_from("async function loadFunding", 1800);
        let wrap_fn = slice_from("async function wrapUsdce", 1700);
        let unwrap_fn = slice_from("async function unwrapPusd", 1700);

        assert!(funding_fn.contains("fetch('/api/wallet/funding')"));
        assert!(wrap_fn.contains("fetch('/api/wallet/wrap-usdce'"));
        assert!(unwrap_fn.contains("fetch('/api/wallet/unwrap-pusd'"));
        assert!(!funding_fn.contains("`${API_PREFIX}/wallet/funding`"));
        assert!(!wrap_fn.contains("`${API_PREFIX}/wallet/wrap-usdce`"));
        assert!(!unwrap_fn.contains("`${API_PREFIX}/wallet/unwrap-pusd`"));
    }

    #[test]
    fn import_chain_history_uses_single_combined_endpoint() {
        let import_fn = slice_from_trades("async function importChainHistory", 2200);

        assert!(import_fn.contains("fetch('/api/trend/import-chain'"));
        assert!(!import_fn.contains("/api/5m/trend/import-chain"));
        assert!(!import_fn.contains("Promise.all(["));
    }

    #[test]
    fn auto_redeem_supports_api_only_trading_wallets_via_relayer() {
        let auto_fn = slice_from_source(WALLET_RS, "pub async fn auto_check_and_redeem", 5000);
        let relayer_fn = slice_from_source(WALLET_RS, "async fn execute_relayer_redeems", 1600);

        assert!(!auto_fn.contains("ensure_direct_onchain_wallet"));
        assert!(auto_fn.contains("configured_trading_wallet_address_for_signer"));
        assert!(auto_fn.contains("execute_redeems_for_config"));
        assert!(relayer_fn.contains("submit_relayer_batch"));
    }

    #[test]
    fn market_buy_uses_fee_budget_and_v2_wire_precision() {
        let market_buy_fn = slice_from_source(
            CLOB_CLIENT_RS,
            "pub async fn build_and_sign_market_buy",
            1200,
        );

        assert!(market_buy_fn.contains("user_usdc_balance: Decimal"));
        assert!(market_buy_fn.contains("normalize_market_buy_usdc_amount"));
        assert!(market_buy_fn.contains(".user_usdc_balance(user_usdc_balance)"));
        assert!(!market_buy_fn.contains(".user_usdc_balance(amount)"));
    }

    #[test]
    fn standard_redeem_routes_through_ctf_collateral_adapter() {
        let wallet_header =
            slice_from_source(WALLET_RS, "const CTF_COLLATERAL_ADAPTER_ADDRESS", 200);
        let direct_fn = slice_from_source(WALLET_RS, "async fn execute_direct_redeems", 2200);
        let relay_fn = slice_from_source(WALLET_RS, "async fn execute_relayer_redeems", 1800);

        assert!(wallet_header.contains("0xAdA100Db00Ca00073811820692005400218FcE1f"));
        assert!(direct_fn.contains("CTF_COLLATERAL_ADAPTER_ADDRESS"));
        assert!(relay_fn.contains("CTF_COLLATERAL_ADAPTER_ADDRESS"));
        assert!(!direct_fn.contains("configured_conditional_tokens_address()?"));
    }

    #[test]
    fn approval_targets_include_ctf_collateral_adapter_for_redeem() {
        let targets_fn = slice_from_source(APPROVAL_RS, "fn approval_targets", 1200);

        assert!(targets_fn.contains("CTF Collateral Adapter"));
        assert!(targets_fn.contains("CTF_COLLATERAL_ADAPTER_ADDRESS"));
    }

    #[test]
    fn approval_execute_supports_gnosis_safe_relayer() {
        let helper_fn =
            slice_from_source(APPROVAL_RS, "async fn execute_safe_wallet_approvals", 2200);
        let api_fn = slice_from_source(APPROVAL_RS, "pub async fn api_execute_approvals", 1800);

        assert!(helper_fn.contains("submit_relayer_batch"));
        assert!(api_fn.contains("SignatureType::GnosisSafe"));
        assert!(!api_fn.contains("当前仅 deposit wallet/POLY_1271 已接入 relayer approval"));
    }
}
