//! API 处理模块

use axum::{
    extract::{
        State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::StatusCode,
    response::{Html, IntoResponse, Json},
};
use std::sync::Arc;

use serde::Deserialize;
use std::sync::LazyLock;
use tokio::sync::Mutex as TokioMutex;

use crate::arb_strategy::config::{
    TrendStrategyConfig, recalculate_all_stats, save_5m_config, save_5m_reverse_config,
    save_5m_stats, save_5m_trades, save_reverse_config, save_stats, save_trades,
};
use crate::arb_strategy::state::AppState;
use crate::arb_strategy::types::{MarketData, PriceUpdate, StrategyStats, TrendTradeRecord};

/// 禁用 token 请求
#[derive(Debug, Deserialize)]
pub struct DisableTokensRequest {
    pub tokens: Vec<String>,
}
use crate::arb_strategy::market::{fetch_5min_markets, fetch_markets};

/// 获取所有市场
pub async fn api_get_markets(State(state): State<Arc<AppState>>) -> Json<Vec<MarketData>> {
    let markets = state.markets.read().await;
    Json(markets.values().cloned().collect())
}

/// 刷新市场数据
pub async fn api_refresh_markets(State(state): State<Arc<AppState>>) -> StatusCode {
    let new_markets = fetch_markets().await;
    // 注意：PTB 由 Chainlink 价格监控模块按“每窗口首价”维护，这里只刷新 markets。

    let mut markets = state.markets.write().await;
    *markets = new_markets;
    StatusCode::OK
}

// ============ 趋势策略 API ============

/// 获取趋势策略配置
pub async fn api_get_trend_config(State(state): State<Arc<AppState>>) -> Json<TrendStrategyConfig> {
    let config = state.trend_config.read().await;
    Json(config.clone())
}

/// 更新趋势策略配置
pub async fn api_update_trend_config(
    State(state): State<Arc<AppState>>,
    Json(new_config): Json<TrendStrategyConfig>,
) -> StatusCode {
    // 保存到文件（持久化）
    if let Err(e) = new_config.save_to_file() {
        eprintln!("⚠️ 保存配置失败: {}", e);
    }

    // 同步 Telegram 全局状态
    crate::arb_strategy::telegram::update_config(
        new_config.telegram_enabled,
        new_config.telegram_bot_token.clone(),
        new_config.telegram_chat_id.clone(),
    );

    // 更新内存中的配置
    let mut config = state.trend_config.write().await;
    *config = new_config;
    StatusCode::OK
}

/// 获取 15min 反转策略配置
pub async fn api_get_reverse_config(
    State(state): State<Arc<AppState>>,
) -> Json<TrendStrategyConfig> {
    let config = state.reverse_config.read().await;
    Json(config.clone())
}

/// 更新 15min 反转策略配置
pub async fn api_update_reverse_config(
    State(state): State<Arc<AppState>>,
    Json(new_config): Json<TrendStrategyConfig>,
) -> StatusCode {
    if let Err(e) = save_reverse_config(&new_config) {
        eprintln!("⚠️ 保存 15m 反转配置失败: {}", e);
    }

    let mut config = state.reverse_config.write().await;
    *config = new_config;
    StatusCode::OK
}

/// 获取趋势交易记录
pub async fn api_get_trend_trades(
    State(state): State<Arc<AppState>>,
) -> Json<Vec<TrendTradeRecord>> {
    let trades = state.trend_trades.read().await;
    Json(trades.clone())
}

/// 获取策略统计
pub async fn api_get_strategy_stats(State(state): State<Arc<AppState>>) -> Json<StrategyStats> {
    let stats = state.strategy_stats.read().await;
    Json(stats.clone())
}

/// 清空趋势交易记录（重置）
pub async fn api_reset_trend_trades(State(state): State<Arc<AppState>>) -> StatusCode {
    {
        let mut trades = state.trend_trades.write().await;
        trades.clear();
        // 清空持久化文件
        let _ = save_trades(&trades);
    }
    {
        let mut stats = state.strategy_stats.write().await;
        *stats = StrategyStats::default();
        let _ = save_stats(&stats);
    }
    println!("🗑️ 已清空所有交易记录和统计数据");
    StatusCode::OK
}

/// 删除模拟交易记录
pub async fn api_delete_paper_trades(
    State(state): State<Arc<AppState>>,
) -> Json<serde_json::Value> {
    let deleted_count;
    {
        let mut trades = state.trend_trades.write().await;
        let original_count = trades.len();
        trades.retain(|t| !t.is_paper);
        deleted_count = original_count - trades.len();
        let _ = save_trades(&trades);
    }

    // 重新计算统计数据
    recalculate_stats(&state).await;

    println!("🧹 已删除 {} 条模拟交易记录", deleted_count);
    Json(serde_json::json!({
        "success": true,
        "deleted_count": deleted_count
    }))
}

/// 删除选中的交易记录
pub async fn api_delete_selected_trades(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<serde_json::Value>,
) -> Json<serde_json::Value> {
    let ids: Vec<String> = match payload.get("ids") {
        Some(serde_json::Value::Array(arr)) => arr
            .iter()
            .filter_map(|v| v.as_str().map(|s| s.to_string()))
            .collect(),
        _ => {
            return Json(serde_json::json!({
                "success": false,
                "message": "无效的请求参数"
            }));
        }
    };

    if ids.is_empty() {
        return Json(serde_json::json!({
            "success": false,
            "message": "未选择任何记录"
        }));
    }

    let deleted_count;
    {
        let mut trades = state.trend_trades.write().await;
        let original_count = trades.len();
        trades.retain(|t| !ids.contains(&t.id));
        deleted_count = original_count - trades.len();
        let _ = save_trades(&trades);
    }

    // 重新计算统计数据
    recalculate_stats(&state).await;

    println!("🗑️ 已删除 {} 条选中的交易记录", deleted_count);
    Json(serde_json::json!({
        "success": true,
        "deleted_count": deleted_count
    }))
}

/// 重新计算统计数据
async fn recalculate_stats(state: &Arc<AppState>) {
    let trades = state.trend_trades.read().await;
    let new_stats = recalculate_all_stats(&trades);
    drop(trades);
    let mut stats = state.strategy_stats.write().await;
    *stats = new_stats;
    let _ = save_stats(&stats);
}

// ============ Token 禁用 API ============

// ============ 手动交易 API ============

#[derive(Debug, Deserialize)]
pub struct ManualTradeRequest {
    pub token: String,
    pub side: String,
}

/// 手动交易（15min 策略）
pub async fn api_manual_trade(
    State(state): State<Arc<AppState>>,
    Json(req): Json<ManualTradeRequest>,
) -> Json<serde_json::Value> {
    let token = req.token.to_uppercase();
    let side = req.side.to_uppercase();
    if side != "UP" && side != "DOWN" {
        return Json(serde_json::json!({"ok": false, "error": "side 必须是 UP 或 DOWN"}));
    }

    let config = state.trend_config.read().await;
    let amount = config.manual_trade_amount;
    let is_paper = config.paper_trading;
    drop(config);

    execute_manual_trade(&state, &token, &side, amount, is_paper, false, "trend").await
}

/// 手动交易（5min 策略）
pub async fn api_manual_trade_5m(
    State(state): State<Arc<AppState>>,
    Json(req): Json<ManualTradeRequest>,
) -> Json<serde_json::Value> {
    let token = req.token.to_uppercase();
    let side = req.side.to_uppercase();
    if side != "UP" && side != "DOWN" {
        return Json(serde_json::json!({"ok": false, "error": "side 必须是 UP 或 DOWN"}));
    }

    let config = state.trend_config_5m.read().await;
    let amount = config.manual_trade_amount;
    let is_paper = config.paper_trading;
    drop(config);

    execute_manual_trade(&state, &token, &side, amount, is_paper, true, "trend").await
}

/// 手动交易（15min 反转策略）
pub async fn api_manual_trade_reverse(
    State(state): State<Arc<AppState>>,
    Json(req): Json<ManualTradeRequest>,
) -> Json<serde_json::Value> {
    let token = req.token.to_uppercase();
    let side = req.side.to_uppercase();
    if side != "UP" && side != "DOWN" {
        return Json(serde_json::json!({"ok": false, "error": "side 必须是 UP 或 DOWN"}));
    }

    let config = state.reverse_config.read().await;
    let amount = config.manual_trade_amount;
    let is_paper = config.paper_trading;
    drop(config);

    execute_manual_trade(&state, &token, &side, amount, is_paper, false, "reverse").await
}

/// 手动交易（5min 反转策略）
pub async fn api_manual_trade_5m_reverse(
    State(state): State<Arc<AppState>>,
    Json(req): Json<ManualTradeRequest>,
) -> Json<serde_json::Value> {
    let token = req.token.to_uppercase();
    let side = req.side.to_uppercase();
    if side != "UP" && side != "DOWN" {
        return Json(serde_json::json!({"ok": false, "error": "side 必须是 UP 或 DOWN"}));
    }

    let config = state.reverse_config_5m.read().await;
    let amount = config.manual_trade_amount;
    let is_paper = config.paper_trading;
    drop(config);

    execute_manual_trade(&state, &token, &side, amount, is_paper, true, "reverse").await
}

async fn execute_manual_trade(
    state: &Arc<AppState>,
    token: &str,
    side: &str,
    amount: f64,
    is_paper: bool,
    is_5m: bool,
    strategy_mode: &str,
) -> Json<serde_json::Value> {
    use crate::arb_strategy::types::{OrderType, TradeEvent, TrendTradeRecord, TrendTradeStatus};

    if amount < 1.0 {
        return Json(serde_json::json!({"ok": false, "error": "交易金额不能小于 $1"}));
    }

    let prefix = match (is_5m, strategy_mode) {
        (true, "reverse") => "[5m 反转] ",
        (true, _) => "[5m] ",
        (false, "reverse") => "[反转] ",
        (false, _) => "",
    };

    // 获取市场数据（key 统一为 "BTC"/"ETH" 等，不加前缀）
    let market = {
        let markets = if is_5m {
            state.markets_5m.read().await
        } else {
            state.markets.read().await
        };
        match markets.get(token) {
            Some(m) => m.clone(),
            None => {
                return Json(
                    serde_json::json!({"ok": false, "error": format!("未找到 {} 市场", token)}),
                );
            }
        }
    };

    if !market.active || !market.accepting_orders {
        return Json(
            serde_json::json!({"ok": false, "error": format!("{} 市场当前不接受下单", token)}),
        );
    }

    // 获取当前 best_bid（参考价）和 best_ask（市价单 worst_price）
    let (best_bid, best_ask): (f64, f64) = {
        let orderbooks = if is_5m {
            state.latest_orderbook_5m.read().await
        } else {
            state.latest_orderbook.read().await
        };
        let ob = orderbooks.get(token).and_then(|m| m.get(side));
        let bid = ob.and_then(|o| o.best_bid).unwrap_or(0.0);
        let ask = ob.and_then(|o| o.best_ask).unwrap_or(0.0);
        (bid, ask)
    };

    if best_bid < 0.01 || best_ask < 0.01 {
        return Json(
            serde_json::json!({"ok": false, "error": format!("无法获取 {} {} 价格 (bid={}, ask={})", token, side, best_bid, best_ask)}),
        );
    }

    let now = chrono::Utc::now();
    let now_ts = now.timestamp();
    let now_ms = now.timestamp_millis();

    // 构建 event_slug
    let slug_prefix = match (is_5m, token) {
        (false, "BTC") => "btc-updown",
        (false, "ETH") => "eth-updown",
        (false, "SOL") => "sol-updown",
        (false, "XRP") => "xrp-updown",
        (true, "BTC") => "btc-updown-5m",
        (true, "ETH") => "eth-updown-5m",
        (true, "SOL") => "sol-updown-5m",
        (true, "XRP") => "xrp-updown-5m",
        _ => "unknown",
    };
    let window_secs: i64 = if is_5m { 300 } else { 900 };
    let current_window = (now_ts / window_secs) * window_secs;
    let window_end = current_window + window_secs;
    let event_slug = format!("{}-{}", slug_prefix, current_window);
    let window_end_str = chrono::DateTime::from_timestamp(window_end, 0)
        .map(|dt| dt.format("%H:%M").to_string())
        .unwrap_or_default();

    let asset_id = if side == "UP" {
        market.up_token_id.clone()
    } else {
        market.down_token_id.clone()
    };

    if is_paper {
        let price = best_bid;
        let shares = (amount / price * 100.0).floor() / 100.0;
        if shares < 1.0 {
            return Json(
                serde_json::json!({"ok": false, "error": "计算出的份额 < 1，金额太小或价格太高"}),
            );
        }

        let trade = TrendTradeRecord {
            id: format!("manual-{}-{}-{}", token, side, now_ms),
            token: token.to_string(),
            side: side.to_string(),
            strategy_mode: strategy_mode.to_string(),
            signal_side: None,
            window_timestamp: current_window,
            buy_price: price,
            sell_price: None,
            shares,
            cost: amount,
            profit: None,
            profit_pct: None,
            status: TrendTradeStatus::Holding,
            is_paper: true,
            created_at: now_ts,
            settled_at: None,
            window_end_time: window_end_str,
            event_slug,
            asset: asset_id,
            buy_pending: false,
            pending_sell_order_id: None,
            pending_sell_created_at: None,
            tx_hashes: vec![],
            events: vec![TradeEvent {
                event_type: "manual_buy".to_string(),
                shares,
                price,
                pnl: 0.0,
                timestamp: now_ts,
                order_id: None,
                tx_hash: None,
            }],
            original_shares: shares,
            pending_shares: 0.0,
            realized_pnl: 0.0,
        };

        // 保存交易记录
        if is_5m {
            let mut trades = state.trend_trades_5m.write().await;
            trades.push(trade.clone());
            let _ = crate::arb_strategy::config::save_5m_trades(&trades);
            let _ = state.trend_trade_5m_tx.send(trade);
        } else {
            let mut trades = state.trend_trades.write().await;
            trades.push(trade.clone());
            let _ = crate::arb_strategy::config::save_trades(&trades);
            let _ = state.trend_trade_tx.send(trade);
        }

        let _ = state
            .log_tx
            .send(crate::arb_strategy::types::LogEvent::info(
                format!(
                    "{}🖱️ 手动模拟买入 {} {} @ {:.0}¢ | ${:.2} → {:.2} shares",
                    prefix,
                    token,
                    side,
                    best_bid * 100.0,
                    amount,
                    shares
                ),
                None,
            ));

        return Json(serde_json::json!({
            "ok": true,
            "paper": true,
            "token": token,
            "side": side,
            "price": best_bid,
            "shares": shares,
            "cost": amount,
        }));
    }

    // 真实交易（worst_price 用 best_ask，买入需要吃卖盘）
    let result = crate::arb_strategy::trade::execute_real_trade(
        &market,
        side,
        amount,
        &OrderType::Market,
        Some(best_ask),
    )
    .await;

    match result {
        Ok(trade_result) => {
            let actual_shares = if trade_result.filled_shares > 0.01 {
                trade_result.filled_shares
            } else {
                (amount / best_bid * 100.0).floor() / 100.0
            };
            let actual_cost = if trade_result.filled_amount > 0.01 {
                trade_result.filled_amount
            } else {
                amount
            };

            crate::arb_strategy::clob_client::deduct_usdc_cache(actual_cost).await;

            let trade = TrendTradeRecord {
                id: format!("manual-{}-{}-{}", token, side, now_ms),
                token: token.to_string(),
                side: side.to_string(),
                strategy_mode: strategy_mode.to_string(),
                signal_side: None,
                window_timestamp: current_window,
                buy_price: actual_cost / actual_shares,
                sell_price: None,
                shares: actual_shares,
                cost: actual_cost,
                profit: None,
                profit_pct: None,
                status: TrendTradeStatus::Holding,
                is_paper: false,
                created_at: now_ts,
                settled_at: None,
                window_end_time: window_end_str,
                event_slug,
                asset: asset_id,
                buy_pending: false,
                pending_sell_order_id: None,
                pending_sell_created_at: None,
                tx_hashes: trade_result.transaction_hashes.clone(),
                events: vec![TradeEvent {
                    event_type: "manual_buy".to_string(),
                    shares: actual_shares,
                    price: actual_cost / actual_shares,
                    pnl: 0.0,
                    timestamp: now_ts,
                    order_id: Some(trade_result.order_id.clone()),
                    tx_hash: trade_result.transaction_hashes.first().cloned(),
                }],
                original_shares: actual_shares,
                pending_shares: 0.0,
                realized_pnl: 0.0,
            };

            if is_5m {
                let mut trades = state.trend_trades_5m.write().await;
                trades.push(trade.clone());
                let _ = crate::arb_strategy::config::save_5m_trades(&trades);
                let _ = state.trend_trade_5m_tx.send(trade);
            } else {
                let mut trades = state.trend_trades.write().await;
                trades.push(trade.clone());
                let _ = crate::arb_strategy::config::save_trades(&trades);
                let _ = state.trend_trade_tx.send(trade);
            }

            let _ = state
                .log_tx
                .send(crate::arb_strategy::types::LogEvent::info(
                    format!(
                        "{}🖱️ 手动买入 {} {} @ {:.0}¢ | ${:.2} → {:.2} shares ({})",
                        prefix,
                        token,
                        side,
                        best_bid * 100.0,
                        actual_cost,
                        actual_shares,
                        trade_result.order_id
                    ),
                    None,
                ));

            Json(serde_json::json!({
                "ok": true,
                "paper": false,
                "token": token,
                "side": side,
                "price": actual_cost / actual_shares,
                "shares": actual_shares,
                "cost": actual_cost,
                "order_id": trade_result.order_id,
            }))
        }
        Err(e) => {
            let _ = state
                .log_tx
                .send(crate::arb_strategy::types::LogEvent::error(
                    format!("{}🖱️ 手动买入失败 {} {}: {}", prefix, token, side, e),
                    None,
                ));
            Json(serde_json::json!({"ok": false, "error": e}))
        }
    }
}

/// 获取当前禁用的 token 列表（15min 策略）
pub async fn api_get_disabled_tokens(State(state): State<Arc<AppState>>) -> Json<Vec<String>> {
    let config = state.trend_config.read().await;
    Json(config.disabled_tokens.clone())
}

/// 获取当前禁用的 token 列表（15min 反转策略）
pub async fn api_get_reverse_disabled_tokens(
    State(state): State<Arc<AppState>>,
) -> Json<Vec<String>> {
    let config = state.reverse_config.read().await;
    Json(config.disabled_tokens.clone())
}

/// 设置禁用的 token 列表（15min 策略）
pub async fn api_disable_tokens(
    State(state): State<Arc<AppState>>,
    Json(req): Json<DisableTokensRequest>,
) -> Json<serde_json::Value> {
    {
        let mut config = state.trend_config.write().await;
        config.disabled_tokens = req.tokens;
        if let Err(e) = config.save_to_file() {
            eprintln!("⚠️ 保存配置失败: {}", e);
        }
    }
    Json(serde_json::json!({"ok": true}))
}

/// 设置禁用的 token 列表（15min 反转策略）
pub async fn api_disable_reverse_tokens(
    State(state): State<Arc<AppState>>,
    Json(req): Json<DisableTokensRequest>,
) -> Json<serde_json::Value> {
    {
        let mut config = state.reverse_config.write().await;
        config.disabled_tokens = req.tokens;
        if let Err(e) = save_reverse_config(&config) {
            eprintln!("⚠️ 保存 15m 反转配置失败: {}", e);
        }
    }
    Json(serde_json::json!({"ok": true}))
}

/// 获取当前禁用的 token 列表（5min 策略）
pub async fn api_get_5m_disabled_tokens(State(state): State<Arc<AppState>>) -> Json<Vec<String>> {
    let config = state.trend_config_5m.read().await;
    Json(config.disabled_tokens.clone())
}

/// 获取当前禁用的 token 列表（5min 反转策略）
pub async fn api_get_5m_reverse_disabled_tokens(
    State(state): State<Arc<AppState>>,
) -> Json<Vec<String>> {
    let config = state.reverse_config_5m.read().await;
    Json(config.disabled_tokens.clone())
}

/// 设置禁用的 token 列表（5min 策略）
pub async fn api_disable_5m_tokens(
    State(state): State<Arc<AppState>>,
    Json(req): Json<DisableTokensRequest>,
) -> Json<serde_json::Value> {
    {
        let mut config = state.trend_config_5m.write().await;
        config.disabled_tokens = req.tokens;
        if let Err(e) = save_5m_config(&config) {
            eprintln!("⚠️ 保存 5m 配置失败: {}", e);
        }
    }
    Json(serde_json::json!({"ok": true}))
}

/// 设置禁用的 token 列表（5min 反转策略）
pub async fn api_disable_5m_reverse_tokens(
    State(state): State<Arc<AppState>>,
    Json(req): Json<DisableTokensRequest>,
) -> Json<serde_json::Value> {
    {
        let mut config = state.reverse_config_5m.write().await;
        config.disabled_tokens = req.tokens;
        if let Err(e) = save_5m_reverse_config(&config) {
            eprintln!("⚠️ 保存 5m 反转配置失败: {}", e);
        }
    }
    Json(serde_json::json!({"ok": true}))
}

/// WebSocket 订单簿流
pub async fn ws_orderbook(
    ws: WebSocketUpgrade,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    ws.on_upgrade(|socket| handle_ws_orderbook(socket, state))
}

async fn send_price_snapshot(socket: &mut WebSocket, state: &Arc<AppState>) -> bool {
    let current_prices = state.current_prices.read().await.clone();
    let price_to_beat = state.price_to_beat.read().await.clone();
    let price_to_beat_5m = state.price_to_beat_5m.read().await.clone();

    for (token, price) in current_prices {
        let update = PriceUpdate {
            price,
            price_to_beat: price_to_beat.get(&token).copied(),
            price_to_beat_5m: price_to_beat_5m.get(&token).copied(),
            timestamp: chrono::Utc::now().timestamp_millis(),
            token,
        };
        if let Ok(json) = serde_json::to_string(&update) {
            let msg = format!(r#"{{"type":"price","data":{}}}"#, json);
            if socket.send(Message::Text(msg.into())).await.is_err() {
                return false;
            }
        }
    }

    true
}

async fn handle_ws_orderbook(mut socket: WebSocket, state: Arc<AppState>) {
    let mut orderbook_rx = state.orderbook_tx.subscribe();
    let mut price_rx = state.price_tx.subscribe();
    let mut trend_trade_rx = state.trend_trade_tx.subscribe();
    let mut log_rx = state.log_tx.subscribe();
    let mut gap_status_rx = state.gap_status_tx.subscribe();

    // 发送当前市场状态
    let markets = state.markets.read().await;
    let markets_json = serde_json::to_string(&*markets).unwrap_or_default();
    let _ = socket
        .send(Message::Text(
            format!(r#"{{"type":"markets","data":{}}}"#, markets_json).into(),
        ))
        .await;
    drop(markets);

    if !send_price_snapshot(&mut socket, &state).await {
        return;
    }

    // 转发订单簿、价格、交易和日志更新
    loop {
        tokio::select! {
            result = orderbook_rx.recv() => {
                match result {
                    Ok(update) => {
                        if let Ok(json) = serde_json::to_string(&update) {
                            let msg = format!(r#"{{"type":"orderbook","data":{}}}"#, json);
                            if socket.send(Message::Text(msg.into())).await.is_err() {
                                break;
                            }
                        }
                    }
                    Err(_) => break,
                }
            }
            result = price_rx.recv() => {
                match result {
                    Ok(update) => {
                        if let Ok(json) = serde_json::to_string(&update) {
                            let msg = format!(r#"{{"type":"price","data":{}}}"#, json);
                            if socket.send(Message::Text(msg.into())).await.is_err() {
                                break;
                            }
                        }
                    }
                    Err(_) => {}
                }
            }
            result = trend_trade_rx.recv() => {
                match result {
                    Ok(trade) => {
                        if let Ok(json) = serde_json::to_string(&trade) {
                            let msg = format!(r#"{{"type":"trend_trade","data":{}}}"#, json);
                            if socket.send(Message::Text(msg.into())).await.is_err() {
                                break;
                            }
                        }
                    }
                    Err(_) => {}
                }
            }
            result = log_rx.recv() => {
                match result {
                    Ok(log_event) => {
                        if let Ok(json) = serde_json::to_string(&log_event) {
                            let msg = format!(r#"{{"type":"log","data":{}}}"#, json);
                            if socket.send(Message::Text(msg.into())).await.is_err() {
                                break;
                            }
                        }
                    }
                    Err(_) => {}
                }
            }
            result = gap_status_rx.recv() => {
                match result {
                    Ok(gap_status) => {
                        if let Ok(json) = serde_json::to_string(&gap_status) {
                            let msg = format!(r#"{{"type":"gap_status","data":{}}}"#, json);
                            if socket.send(Message::Text(msg.into())).await.is_err() {
                                break;
                            }
                        }
                    }
                    Err(_) => {}
                }
            }
            msg = socket.recv() => {
                match msg {
                    Some(Ok(Message::Close(_))) | None => break,
                    _ => {}
                }
            }
        }
    }
}

/// 主页 HTML
pub async fn index_html() -> Html<&'static str> {
    Html(include_str!("../html/frontend.html"))
}

/// 交易记录页面
pub async fn trades_html() -> Html<&'static str> {
    Html(include_str!("../html/trades.html"))
}

/// 跟单页面 HTML
// ============ 5 分钟策略 API ============

pub async fn api_get_5m_markets(State(state): State<Arc<AppState>>) -> Json<Vec<MarketData>> {
    let markets = state.markets_5m.read().await;
    Json(markets.values().cloned().collect())
}

pub async fn api_refresh_5m_markets(State(state): State<Arc<AppState>>) -> StatusCode {
    let new_markets = fetch_5min_markets().await;
    let mut markets = state.markets_5m.write().await;
    *markets = new_markets;
    StatusCode::OK
}

pub async fn api_get_5m_trend_config(
    State(state): State<Arc<AppState>>,
) -> Json<TrendStrategyConfig> {
    let config = state.trend_config_5m.read().await;
    Json(config.clone())
}

pub async fn api_update_5m_trend_config(
    State(state): State<Arc<AppState>>,
    Json(new_config): Json<TrendStrategyConfig>,
) -> StatusCode {
    let _ = save_5m_config(&new_config);

    // 同步 Telegram 全局状态
    crate::arb_strategy::telegram::update_config(
        new_config.telegram_enabled,
        new_config.telegram_bot_token.clone(),
        new_config.telegram_chat_id.clone(),
    );

    let mut config = state.trend_config_5m.write().await;
    *config = new_config;
    StatusCode::OK
}

pub async fn api_get_5m_reverse_config(
    State(state): State<Arc<AppState>>,
) -> Json<TrendStrategyConfig> {
    let config = state.reverse_config_5m.read().await;
    Json(config.clone())
}

pub async fn api_update_5m_reverse_config(
    State(state): State<Arc<AppState>>,
    Json(new_config): Json<TrendStrategyConfig>,
) -> StatusCode {
    let _ = save_5m_reverse_config(&new_config);
    let mut config = state.reverse_config_5m.write().await;
    *config = new_config;
    StatusCode::OK
}

pub async fn api_get_5m_trend_trades(
    State(state): State<Arc<AppState>>,
) -> Json<Vec<TrendTradeRecord>> {
    let trades = state.trend_trades_5m.read().await;
    Json(trades.clone())
}

pub async fn api_get_5m_strategy_stats(State(state): State<Arc<AppState>>) -> Json<StrategyStats> {
    let stats = state.strategy_stats_5m.read().await;
    Json(stats.clone())
}

pub async fn api_reset_5m_trend_trades(State(state): State<Arc<AppState>>) -> StatusCode {
    {
        let mut trades = state.trend_trades_5m.write().await;
        trades.clear();
        let _ = save_5m_trades(&trades);
    }
    {
        let mut stats = state.strategy_stats_5m.write().await;
        *stats = StrategyStats::default();
        let _ = save_5m_stats(&stats);
    }
    StatusCode::OK
}

pub async fn api_delete_5m_paper_trades(
    State(state): State<Arc<AppState>>,
) -> Json<serde_json::Value> {
    let deleted_count;
    {
        let mut trades = state.trend_trades_5m.write().await;
        let original_count = trades.len();
        trades.retain(|t| !t.is_paper);
        deleted_count = original_count - trades.len();
        let _ = save_5m_trades(&trades);
    }
    recalculate_5m_stats(&state).await;
    Json(serde_json::json!({ "success": true, "deleted_count": deleted_count }))
}

pub async fn api_delete_5m_selected_trades(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<serde_json::Value>,
) -> Json<serde_json::Value> {
    let ids: Vec<String> = match payload.get("ids") {
        Some(serde_json::Value::Array(arr)) => arr
            .iter()
            .filter_map(|v| v.as_str().map(|s| s.to_string()))
            .collect(),
        _ => return Json(serde_json::json!({ "success": false, "message": "无效的请求参数" })),
    };
    if ids.is_empty() {
        return Json(serde_json::json!({ "success": false, "message": "未选择任何记录" }));
    }
    let deleted_count;
    {
        let mut trades = state.trend_trades_5m.write().await;
        let original_count = trades.len();
        trades.retain(|t| !ids.contains(&t.id));
        deleted_count = original_count - trades.len();
        let _ = save_5m_trades(&trades);
    }
    recalculate_5m_stats(&state).await;
    Json(serde_json::json!({ "success": true, "deleted_count": deleted_count }))
}

async fn recalculate_5m_stats(state: &Arc<AppState>) {
    let trades = state.trend_trades_5m.read().await;
    let new_stats = recalculate_all_stats(&trades);
    drop(trades);
    let mut stats = state.strategy_stats_5m.write().await;
    *stats = new_stats;
    let _ = save_5m_stats(&stats);
}

/// 5 分钟 WebSocket 订单簿流
pub async fn ws_orderbook_5m(
    ws: WebSocketUpgrade,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    ws.on_upgrade(|socket| handle_ws_orderbook_5m(socket, state))
}

/// Telegram 测试发送
pub async fn api_telegram_test(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let config = state.trend_config.read().await;
    if config.telegram_bot_token.is_empty() || config.telegram_chat_id.is_empty() {
        return Json(serde_json::json!({"ok": false, "error": "未配置 Bot Token 或 Chat ID"}));
    }
    match crate::arb_strategy::telegram::send_test(
        &config.telegram_bot_token,
        &config.telegram_chat_id,
    )
    .await
    {
        Ok(_) => Json(serde_json::json!({"ok": true})),
        Err(e) => Json(serde_json::json!({"ok": false, "error": e})),
    }
}

// ============ 代理 API ============

/// 代理设置请求
#[derive(Debug, Deserialize)]
pub struct ProxyRequest {
    pub enabled: bool,
    #[serde(default)]
    pub url: String,
}

/// 获取代理状态
pub async fn api_get_proxy() -> Json<serde_json::Value> {
    let (enabled, url) = crate::arb_strategy::clob_client::get_proxy_status().await;
    Json(serde_json::json!({
        "enabled": enabled,
        "url": url,
    }))
}

/// 更新代理设置
pub async fn api_set_proxy(Json(req): Json<ProxyRequest>) -> Json<serde_json::Value> {
    crate::arb_strategy::clob_client::set_proxy(req.enabled, req.url).await;
    Json(serde_json::json!({
        "ok": true,
        "http_sdk_proxy": req.enabled,
        "websocket_sdk_proxy": false,
        "warning": if req.enabled {
            Some("v2 SDK WebSocket 不支持运行时代理；WS 监控会阻止直连并等待关闭代理或进程级透明代理")
        } else {
            None
        }
    }))
}

async fn handle_ws_orderbook_5m(mut socket: WebSocket, state: Arc<AppState>) {
    let mut orderbook_rx = state.orderbook_5m_tx.subscribe();
    let mut price_rx = state.price_tx.subscribe();
    let mut trade_rx = state.trend_trade_5m_tx.subscribe();
    let mut log_rx = state.log_tx.subscribe();
    let mut gap_status_rx = state.gap_status_tx.subscribe();

    let markets = state.markets_5m.read().await;
    let markets_json = serde_json::to_string(&*markets).unwrap_or_default();
    let _ = socket
        .send(Message::Text(
            format!(r#"{{"type":"markets","data":{}}}"#, markets_json).into(),
        ))
        .await;
    drop(markets);

    if !send_price_snapshot(&mut socket, &state).await {
        return;
    }

    loop {
        tokio::select! {
            result = orderbook_rx.recv() => {
                match result {
                    Ok(update) => {
                        if let Ok(json) = serde_json::to_string(&update) {
                            let msg = format!(r#"{{"type":"orderbook","data":{}}}"#, json);
                            if socket.send(Message::Text(msg.into())).await.is_err() { break; }
                        }
                    }
                    Err(_) => break,
                }
            }
            result = price_rx.recv() => {
                if let Ok(update) = result {
                    if let Ok(json) = serde_json::to_string(&update) {
                        let msg = format!(r#"{{"type":"price","data":{}}}"#, json);
                        if socket.send(Message::Text(msg.into())).await.is_err() { break; }
                    }
                }
            }
            result = trade_rx.recv() => {
                if let Ok(trade) = result {
                    if let Ok(json) = serde_json::to_string(&trade) {
                        let msg = format!(r#"{{"type":"trend_trade","data":{}}}"#, json);
                        if socket.send(Message::Text(msg.into())).await.is_err() { break; }
                    }
                }
            }
            result = log_rx.recv() => {
                if let Ok(log_event) = result {
                    if let Ok(json) = serde_json::to_string(&log_event) {
                        let msg = format!(r#"{{"type":"log","data":{}}}"#, json);
                        if socket.send(Message::Text(msg.into())).await.is_err() { break; }
                    }
                }
            }
            result = gap_status_rx.recv() => {
                if let Ok(gap_status) = result {
                    if let Ok(json) = serde_json::to_string(&gap_status) {
                        let msg = format!(r#"{{"type":"gap_status","data":{}}}"#, json);
                        if socket.send(Message::Text(msg.into())).await.is_err() { break; }
                    }
                }
            }
            msg = socket.recv() => {
                match msg {
                    Some(Ok(Message::Close(_))) | None => break,
                    _ => {}
                }
            }
        }
    }
}

// ==================== Shadowsocks 管理 ====================

static SS_PROCESS_PID: LazyLock<TokioMutex<Option<u32>>> = LazyLock::new(|| TokioMutex::new(None));

const SS_CONFIG_PATH: &str = "ss-config.json";

fn find_sslocal_binary() -> Option<String> {
    let candidates = ["/opt/homebrew/bin/sslocal", "/usr/local/bin/sslocal"];
    for path in &candidates {
        if std::path::Path::new(path).exists() {
            return Some(path.to_string());
        }
    }
    if let Ok(output) = std::process::Command::new("which").arg("sslocal").output() {
        if output.status.success() {
            let path = String::from_utf8_lossy(&output.stdout).trim().to_string();
            if !path.is_empty() {
                return Some(path);
            }
        }
    }
    None
}

fn find_obfs_plugin() -> Option<String> {
    let candidates = ["/opt/homebrew/bin/obfs-local", "/usr/local/bin/obfs-local"];
    for path in &candidates {
        if std::path::Path::new(path).exists() {
            return Some(path.to_string());
        }
    }
    if let Ok(output) = std::process::Command::new("which")
        .arg("obfs-local")
        .output()
    {
        if output.status.success() {
            let path = String::from_utf8_lossy(&output.stdout).trim().to_string();
            if !path.is_empty() {
                return Some(path);
            }
        }
    }
    None
}

fn is_ss_process_alive(pid: u32) -> bool {
    std::process::Command::new("kill")
        .args(["-0", &pid.to_string()])
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

fn kill_existing_sslocal() {
    if let Ok(output) = std::process::Command::new("pgrep")
        .arg("-f")
        .arg("sslocal")
        .output()
    {
        if output.status.success() {
            let pids = String::from_utf8_lossy(&output.stdout);
            for pid_str in pids.lines() {
                if let Ok(pid) = pid_str.trim().parse::<u32>() {
                    let _ = std::process::Command::new("kill")
                        .arg(pid.to_string())
                        .output();
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(500));
        }
    }
}

/// GET /api/ss/status
pub async fn api_ss_status() -> Json<serde_json::Value> {
    let sslocal_installed = find_sslocal_binary().is_some();
    let obfs_installed = find_obfs_plugin().is_some();
    let config_exists = std::path::Path::new(SS_CONFIG_PATH).exists();

    let needs_obfs = if config_exists {
        std::fs::read_to_string(SS_CONFIG_PATH)
            .ok()
            .and_then(|c| serde_json::from_str::<serde_json::Value>(&c).ok())
            .and_then(|v| {
                v.get("plugin")
                    .and_then(|p| p.as_str())
                    .map(|s| !s.is_empty())
            })
            .unwrap_or(false)
    } else {
        false
    };

    let pid_guard = SS_PROCESS_PID.lock().await;
    let running = match *pid_guard {
        Some(pid) => is_ss_process_alive(pid),
        None => std::process::Command::new("pgrep")
            .arg("-f")
            .arg("sslocal")
            .output()
            .map(|o| o.status.success())
            .unwrap_or(false),
    };
    let pid = pid_guard.unwrap_or(0);
    drop(pid_guard);

    Json(serde_json::json!({
        "sslocal_installed": sslocal_installed,
        "obfs_installed": obfs_installed,
        "needs_obfs": needs_obfs,
        "config_exists": config_exists,
        "running": running,
        "pid": pid,
    }))
}

/// POST /api/ss/install
pub async fn api_ss_install() -> Json<serde_json::Value> {
    let brew_exists = std::process::Command::new("which")
        .arg("brew")
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false);

    if !brew_exists {
        return Json(serde_json::json!({
            "ok": false,
            "error": "未检测到 Homebrew，请先安装: /bin/bash -c \"$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)\""
        }));
    }

    let mut steps = Vec::new();

    if find_sslocal_binary().is_none() {
        let output = std::process::Command::new("brew")
            .args(["install", "shadowsocks-rust"])
            .output();
        match output {
            Ok(o) if o.status.success() => steps.push("shadowsocks-rust 安装成功".to_string()),
            Ok(o) => {
                let err = String::from_utf8_lossy(&o.stderr);
                return Json(
                    serde_json::json!({ "ok": false, "error": format!("安装 shadowsocks-rust 失败: {}", err) }),
                );
            }
            Err(e) => {
                return Json(
                    serde_json::json!({ "ok": false, "error": format!("执行 brew 失败: {}", e) }),
                );
            }
        }
    } else {
        steps.push("sslocal 已安装".to_string());
    }

    let needs_obfs = std::fs::read_to_string(SS_CONFIG_PATH)
        .ok()
        .and_then(|c| serde_json::from_str::<serde_json::Value>(&c).ok())
        .and_then(|v| {
            v.get("plugin")
                .and_then(|p| p.as_str())
                .map(|s| !s.is_empty())
        })
        .unwrap_or(false);

    if needs_obfs && find_obfs_plugin().is_none() {
        let output = std::process::Command::new("brew")
            .args(["install", "simple-obfs"])
            .output();
        match output {
            Ok(o) if o.status.success() => steps.push("simple-obfs 安装成功".to_string()),
            Ok(o) => {
                let err = String::from_utf8_lossy(&o.stderr);
                steps.push(format!("安装 simple-obfs 失败 (非致命): {}", err));
            }
            Err(e) => steps.push(format!("执行 brew install simple-obfs 失败: {}", e)),
        }
    } else if needs_obfs {
        steps.push("obfs-local 已安装".to_string());
    }

    Json(serde_json::json!({ "ok": true, "steps": steps }))
}

/// POST /api/ss/start
pub async fn api_ss_start() -> Json<serde_json::Value> {
    {
        let mut pid_guard = SS_PROCESS_PID.lock().await;
        if let Some(pid) = *pid_guard {
            if is_ss_process_alive(pid) {
                let _ = std::process::Command::new("kill")
                    .arg(pid.to_string())
                    .output();
                std::thread::sleep(std::time::Duration::from_millis(300));
            }
        }
        *pid_guard = None;
    }
    kill_existing_sslocal();

    let sslocal = match find_sslocal_binary() {
        Some(p) => p,
        None => {
            return Json(
                serde_json::json!({ "ok": false, "error": "sslocal 未安装，请先点击安装" }),
            );
        }
    };

    if !std::path::Path::new(SS_CONFIG_PATH).exists() {
        return Json(
            serde_json::json!({ "ok": false, "error": format!("配置文件 {} 不存在", SS_CONFIG_PATH) }),
        );
    }

    let local_port = std::fs::read_to_string(SS_CONFIG_PATH)
        .ok()
        .and_then(|c| serde_json::from_str::<serde_json::Value>(&c).ok())
        .and_then(|v| v.get("local_port").and_then(|p| p.as_u64()))
        .unwrap_or(1080);

    let child = std::process::Command::new(&sslocal)
        .args(["-c", SS_CONFIG_PATH])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn();

    match child {
        Ok(c) => {
            let pid = c.id();
            {
                let mut pid_guard = SS_PROCESS_PID.lock().await;
                *pid_guard = Some(pid);
            }
            tokio::time::sleep(tokio::time::Duration::from_millis(800)).await;

            if is_ss_process_alive(pid) {
                let proxy_url = format!("socks5://127.0.0.1:{}", local_port);
                crate::arb_strategy::clob_client::set_proxy(true, proxy_url.clone()).await;

                Json(serde_json::json!({
                    "ok": true,
                    "pid": pid,
                    "proxy_url": proxy_url,
                    "message": format!("SS 已启动 (PID: {}), 代理自动设为 {}", pid, proxy_url)
                }))
            } else {
                Json(serde_json::json!({
                    "ok": false,
                    "error": "sslocal 启动后立即退出，请检查 ss-config.json 配置是否正确"
                }))
            }
        }
        Err(e) => {
            Json(serde_json::json!({ "ok": false, "error": format!("启动 sslocal 失败: {}", e) }))
        }
    }
}

/// POST /api/ss/stop
pub async fn api_ss_stop() -> Json<serde_json::Value> {
    {
        let mut pid_guard = SS_PROCESS_PID.lock().await;
        if let Some(pid) = *pid_guard {
            let _ = std::process::Command::new("kill")
                .arg(pid.to_string())
                .output();
            *pid_guard = None;
        }
    }
    kill_existing_sslocal();
    Json(serde_json::json!({ "ok": true, "message": "SS 已停止" }))
}

/// GET /api/ss/config
pub async fn api_ss_get_config() -> Json<serde_json::Value> {
    match std::fs::read_to_string(SS_CONFIG_PATH) {
        Ok(content) => {
            if let Ok(mut val) = serde_json::from_str::<serde_json::Value>(&content) {
                if let Some(pw) = val
                    .get("password")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
                {
                    let masked = if pw.len() > 4 {
                        format!("{}****", &pw[..4])
                    } else {
                        "****".to_string()
                    };
                    val["password"] = serde_json::Value::String(masked);
                }
                Json(val)
            } else {
                Json(serde_json::json!({ "error": "配置文件格式错误" }))
            }
        }
        Err(_) => Json(serde_json::json!({ "error": "配置文件不存在", "path": SS_CONFIG_PATH })),
    }
}

#[derive(Debug, Deserialize)]
pub struct SsConfigRequest {
    pub server: String,
    pub server_port: u16,
    pub password: String,
    pub method: Option<String>,
    pub local_address: Option<String>,
    pub local_port: Option<u16>,
    pub plugin: Option<String>,
    pub plugin_opts: Option<String>,
}

/// POST /api/ss/config
pub async fn api_ss_set_config(Json(req): Json<SsConfigRequest>) -> Json<serde_json::Value> {
    let mut config = serde_json::json!({
        "server": req.server,
        "server_port": req.server_port,
        "password": req.password,
        "method": req.method.unwrap_or_else(|| "chacha20-ietf-poly1305".to_string()),
        "local_address": req.local_address.unwrap_or_else(|| "127.0.0.1".to_string()),
        "local_port": req.local_port.unwrap_or(1080),
    });
    if let Some(plugin) = &req.plugin {
        if !plugin.is_empty() {
            config["plugin"] = serde_json::Value::String(plugin.clone());
            if let Some(opts) = &req.plugin_opts {
                config["plugin_opts"] = serde_json::Value::String(opts.clone());
            }
        }
    }
    match std::fs::write(
        SS_CONFIG_PATH,
        serde_json::to_string_pretty(&config).unwrap_or_default(),
    ) {
        Ok(_) => Json(serde_json::json!({ "ok": true })),
        Err(e) => Json(serde_json::json!({ "ok": false, "error": format!("写入配置失败: {}", e) })),
    }
}
