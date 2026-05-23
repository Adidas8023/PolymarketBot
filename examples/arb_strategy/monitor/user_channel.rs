//! 用户频道监控模块
//!
//! 订阅 WebSocket User Channel 获取实时订单状态更新：
//! - TradeMessage: 成交通知
//! - OrderMessage: 订单状态变化（下单/取消/更新）
//!
//! 比轮询 REST API 更快，适合高频交易场景

use backoff::ExponentialBackoff;
use backoff::backoff::Backoff;
use futures::StreamExt;
use polymarket_client_sdk_v2::auth::Credentials;
use polymarket_client_sdk_v2::clob::types::OrderStatusType;
use polymarket_client_sdk_v2::clob::ws::types::response::OrderMessageType;
use polymarket_client_sdk_v2::clob::ws::{Client as WsClient, OrderMessage};
use polymarket_client_sdk_v2::types::Address;
use rust_decimal::prelude::ToPrimitive;
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, error, info, warn};

use crate::arb_strategy::state::AppState;

/// 订单状态缓存条目
#[derive(Debug, Clone)]
pub struct OrderStatusCache {
    pub status: OrderStatusType,
    pub size_matched: f64,
    pub original_size: f64,
    pub updated_at: i64,
}

/// 交易事件（用于广播给前端）
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct TradeEvent {
    pub event_type: String,
    pub order_id: String,
    pub asset_id: String,
    pub side: String,
    pub size: f64,
    pub price: f64,
    pub status: String,
    pub timestamp: i64,
}

/// 创建指数退避配置
fn create_backoff() -> ExponentialBackoff {
    ExponentialBackoff {
        initial_interval: Duration::from_secs(1),
        max_interval: Duration::from_secs(60),
        max_elapsed_time: None, // 永不放弃
        multiplier: 2.0,
        ..ExponentialBackoff::default()
    }
}

/// 启动用户频道监控
///
/// 需要 API credentials 进行认证
pub async fn start_user_channel_monitor(state: Arc<AppState>) {
    // 启动持仓校准任务（每 60 秒同步一次）
    let calibration_state = state.clone();
    tokio::spawn(async move {
        start_positions_calibration(calibration_state).await;
    });

    let mut backoff = create_backoff();

    loop {
        // 获取 API credentials
        let (credentials, wallet_address) = match get_credentials_and_address().await {
            Ok(creds) => creds,
            Err(e) => {
                warn!("❌ 无法获取 API credentials: {}", e);
                tokio::time::sleep(Duration::from_secs(30)).await;
                continue;
            }
        };

        // 获取当前市场的 token_ids（合并 15min + 5min 市场）
        let token_ids: Vec<String> = {
            let m15 = state.markets.read().await;
            let m5 = state.markets_5m.read().await;
            let mut ids: Vec<String> = m15
                .values()
                .filter(|m| m.active)
                .flat_map(|m| vec![m.up_token_id.clone(), m.down_token_id.clone()])
                .collect();
            for m in m5.values().filter(|m| m.active) {
                if !ids.contains(&m.up_token_id) {
                    ids.push(m.up_token_id.clone());
                }
                if !ids.contains(&m.down_token_id) {
                    ids.push(m.down_token_id.clone());
                }
            }
            ids
        };

        if token_ids.is_empty() {
            debug!("⏳ 无活跃市场，等待...");
            tokio::time::sleep(Duration::from_secs(5)).await;
            continue;
        }

        info!(count = token_ids.len() / 2, "📡 连接 User Channel");

        if let Some(proxy_url) = crate::arb_strategy::clob_client::runtime_proxy_enabled().await {
            error!(
                proxy = %proxy_url,
                "❌ v2 SDK User WebSocket 不支持运行时代理，已阻止直连"
            );
            let wait = backoff.next_backoff().unwrap_or(Duration::from_secs(30));
            tokio::time::sleep(wait).await;
            continue;
        }

        // 创建认证的 WebSocket 客户端
        let ws = WsClient::default();
        let ws = match ws.authenticate(credentials.clone(), wallet_address) {
            Ok(client) => client,
            Err(e) => {
                error!(error = %e, "❌ WebSocket 认证失败");
                let wait = backoff.next_backoff().unwrap_or(Duration::from_secs(30));
                tokio::time::sleep(wait).await;
                continue;
            }
        };

        // 订阅用户事件（订单 + 成交）
        match ws.subscribe_user_events(vec![]) {
            Ok(stream) => {
                backoff.reset();
                info!("✅ User Channel 已连接");

                let mut stream = Box::pin(stream);
                let mut msg_count = 0u64;

                loop {
                    let timeout =
                        tokio::time::timeout(Duration::from_secs(60), stream.next()).await;

                    match timeout {
                        Ok(Some(Ok(msg))) => {
                            msg_count += 1;

                            // 根据消息类型分发处理
                            match msg {
                                polymarket_client_sdk_v2::clob::ws::WsMessage::Order(order) => {
                                    process_order_message(&state, order).await;
                                }
                                polymarket_client_sdk_v2::clob::ws::WsMessage::Trade(trade) => {
                                    process_trade_message(&state, trade).await;
                                }
                                _ => {}
                            }

                            if msg_count % 100 == 0 {
                                debug!(count = msg_count, "📨 User Channel 消息");
                            }
                        }
                        Ok(Some(Err(e))) => {
                            error!(error = %e, "❌ User Channel 错误");
                            break;
                        }
                        Ok(None) => {
                            warn!("⚠️ User Channel 流结束");
                            break;
                        }
                        Err(_) => {
                            // 超时是正常的，继续等待
                            debug!("⏱️ User Channel 等待消息中...");
                        }
                    }
                }
            }
            Err(e) => {
                let wait_duration = backoff.next_backoff().unwrap_or(Duration::from_secs(30));
                error!(
                    error = %e,
                    wait_secs = wait_duration.as_secs(),
                    "❌ User Channel 订阅失败"
                );
                tokio::time::sleep(wait_duration).await;
            }
        }
    }
}

/// 将 WS 订单成交更新应用到交易记录（15min/5min 通用）
fn apply_ws_order_update(
    trade: &mut crate::arb_strategy::types::TrendTradeRecord,
    order_id: &str,
    is_sell: bool,
    size_matched: f64,
    price: f64,
) {
    use crate::arb_strategy::types::TrendTradeStatus;

    let is_sell_order = trade.pending_sell_order_id.as_ref().map(|s| s.as_str()) == Some(order_id);

    if is_sell_order || is_sell {
        let sell_amount = size_matched * price;
        let sell_pnl = sell_amount - trade.cost;
        let total_profit = trade.realized_pnl + sell_pnl;
        let original_cost = trade.cost
            + trade
                .events
                .iter()
                .filter(|e| e.event_type.contains("stop_loss"))
                .map(|e| e.shares * trade.buy_price)
                .sum::<f64>();
        let profit_pct = if original_cost > 0.0 {
            total_profit / original_cost * 100.0
        } else {
            0.0
        };

        trade.sell_price = Some(price);
        trade.profit = Some(total_profit);
        trade.profit_pct = Some(profit_pct);
        trade.pending_sell_order_id = None;
        trade.settled_at = Some(chrono::Utc::now().timestamp());

        if price >= 0.99 {
            trade.status = TrendTradeStatus::SoldAt99;
        } else if price < trade.buy_price {
            trade.status = TrendTradeStatus::StopLoss;
        } else {
            trade.status = TrendTradeStatus::SoldAt99;
        }

        info!(
            "💰 [WS] 卖单成交确认: {} {} @ {:.1}¢ | 盈亏: ${:.2} ({:.1}%)",
            trade.token,
            trade.side,
            price * 100.0,
            total_profit,
            profit_pct
        );
    } else {
        trade.buy_pending = false;
        trade.shares = size_matched;
        trade.cost = size_matched * trade.buy_price;

        info!(
            "💰 [WS] 买单成交确认: {} {} @ {:.0}¢ | 成交 {:.2} 股",
            trade.token,
            trade.side,
            trade.buy_price * 100.0,
            size_matched
        );
    }
}

/// 处理订单状态消息
async fn process_order_message(state: &Arc<AppState>, order: OrderMessage) {
    use crate::arb_strategy::config::save_trades;

    let msg_type = order.msg_type.as_ref();
    let size_matched: f64 = order
        .size_matched
        .map(|d| d.to_f64().unwrap_or(0.0))
        .unwrap_or(0.0);
    let original_size: f64 = order
        .original_size
        .map(|d| d.to_f64().unwrap_or(0.0))
        .unwrap_or(0.0);
    let price: f64 = order.price.to_f64().unwrap_or(0.0);
    let order_id = order.id.clone();
    let is_sell = matches!(
        order.side,
        polymarket_client_sdk_v2::clob::types::Side::Sell
    );

    // 根据消息类型判断订单状态
    let status = match msg_type {
        Some(OrderMessageType::Placement) => OrderStatusType::Live,
        Some(OrderMessageType::Cancellation) => OrderStatusType::Canceled,
        Some(OrderMessageType::Update) => {
            // 检查是否完全成交
            if size_matched >= original_size && original_size > 0.0 {
                OrderStatusType::Matched
            } else {
                OrderStatusType::Live
            }
        }
        _ => OrderStatusType::Live,
    };

    let msg_type_str = match msg_type {
        Some(OrderMessageType::Placement) => "PLACEMENT",
        Some(OrderMessageType::Cancellation) => "CANCELLATION",
        Some(OrderMessageType::Update) => "UPDATE",
        Some(OrderMessageType::Unknown(s)) => s.as_str(),
        Some(_) => "UNKNOWN",
        None => "UNKNOWN",
    };

    let status_emoji = match msg_type {
        Some(OrderMessageType::Placement) => "📝",
        Some(OrderMessageType::Cancellation) => "❌",
        Some(OrderMessageType::Update) => {
            if status == OrderStatusType::Matched {
                "✅"
            } else {
                "🔄"
            }
        }
        _ => "❓",
    };

    let asset_id_str = order.asset_id.to_string();
    info!(
        "{} 订单更新: {} {} @ {:.1}¢ | matched={:.2}/{:.2} | type={} (id={})",
        status_emoji,
        &asset_id_str[..8.min(asset_id_str.len())],
        format!("{:?}", order.side),
        price * 100.0,
        size_matched,
        original_size,
        msg_type_str,
        order_id
    );

    // 更新订单状态缓存
    state.order_status_cache.insert(
        order_id.clone(),
        OrderStatusCache {
            status: status.clone(),
            size_matched,
            original_size,
            updated_at: chrono::Utc::now().timestamp_millis(),
        },
    );

    // ★ 核心改进：当订单成交时，自动同步到 trades（同时搜索 15min 和 5min）
    if status == OrderStatusType::Matched && size_matched > 0.0 {
        // 先在 15min trades 中查找
        let found_in_15m = {
            let mut trades = state.trend_trades.write().await;
            let trade_idx = trades.iter().position(|t| {
                t.id == order_id || t.pending_sell_order_id.as_ref() == Some(&order_id)
            });
            if let Some(idx) = trade_idx {
                let trade = &mut trades[idx];
                apply_ws_order_update(trade, &order_id, is_sell, size_matched, price);
                if let Err(e) = save_trades(&trades) {
                    error!("⚠️ [WS] 保存 15m 交易记录失败: {}", e);
                }
                true
            } else {
                false
            }
        };

        // 15min 没找到，在 5min trades 中查找
        if !found_in_15m {
            let mut trades_5m = state.trend_trades_5m.write().await;
            let trade_idx = trades_5m.iter().position(|t| {
                t.id == order_id || t.pending_sell_order_id.as_ref() == Some(&order_id)
            });
            if let Some(idx) = trade_idx {
                let trade = &mut trades_5m[idx];
                apply_ws_order_update(trade, &order_id, is_sell, size_matched, price);
                if let Err(e) = crate::arb_strategy::config::save_5m_trades(&trades_5m) {
                    error!("⚠️ [WS] 保存 5m 交易记录失败: {}", e);
                }
            }
        }
    }

    // 广播订单事件给前端
    if state
        .trade_event_tx
        .send(TradeEvent {
            event_type: format!("ORDER_{}", msg_type_str),
            order_id,
            asset_id: asset_id_str,
            side: format!("{:?}", order.side),
            size: original_size,
            price,
            status: format!("{:?}", status),
            timestamp: chrono::Utc::now().timestamp_millis(),
        })
        .is_err()
    {
        tracing::warn!("trade_event channel has no receivers");
    }
}

/// 从缓存查询订单状态
///
/// 返回 (状态, 已成交数量, 原始数量)
#[allow(dead_code)]
pub fn query_order_status_from_cache(
    state: &Arc<AppState>,
    order_id: &str,
) -> Option<(OrderStatusType, f64, f64)> {
    state.order_status_cache.get(order_id).map(|entry| {
        (
            entry.status.clone(),
            entry.size_matched,
            entry.original_size,
        )
    })
}

/// 处理成交消息 - 更新持仓缓存
async fn process_trade_message(
    state: &Arc<AppState>,
    trade: polymarket_client_sdk_v2::clob::ws::TradeMessage,
) {
    use polymarket_client_sdk_v2::clob::types::Side;

    let size: f64 = trade.size.to_f64().unwrap_or(0.0);
    let price: f64 = trade.price.to_f64().unwrap_or(0.0);
    let asset_id = trade.asset_id.to_string();
    let is_buy = matches!(trade.side, Side::Buy);

    let asset_id_short = &asset_id[..8.min(asset_id.len())];
    info!(
        "💰 [WS] 成交: {} {} {:.2} 股 @ {:.1}¢ (id={})",
        asset_id_short,
        if is_buy { "买入" } else { "卖出" },
        size,
        price * 100.0,
        trade.id
    );

    // ★ 更新持仓缓存（使用 alter 实现原子更新，避免 DashMap 竞态）
    if size > 0.0 {
        state.positions_cache.entry(asset_id.clone()).or_insert(0.0);
        state.positions_cache.alter(&asset_id, |_, v| {
            if is_buy {
                v + size
            } else {
                (v - size).max(0.0)
            }
        });
        let new_val = state
            .positions_cache
            .get(&asset_id)
            .map(|v| *v)
            .unwrap_or(0.0);
        if is_buy {
            info!(
                "📦 [WS] 持仓增加: {} +{:.2} → {:.2}",
                asset_id_short, size, new_val
            );
        } else {
            info!(
                "📦 [WS] 持仓减少: {} -{:.2} → {:.2}",
                asset_id_short, size, new_val
            );
        }
    }

    // 广播给前端
    if state
        .trade_event_tx
        .send(TradeEvent {
            event_type: "TRADE_FILL".to_string(),
            order_id: trade.id,
            asset_id,
            side: if is_buy {
                "BUY".to_string()
            } else {
                "SELL".to_string()
            },
            size,
            price,
            status: "FILLED".to_string(),
            timestamp: chrono::Utc::now().timestamp_millis(),
        })
        .is_err()
    {
        tracing::warn!("trade_event channel has no receivers");
    }
}

/// 启动持仓校准任务（定期同步链上数据）
async fn start_positions_calibration(state: Arc<AppState>) {
    use polymarket_client_sdk_v2::data::Client as DataClient;
    use polymarket_client_sdk_v2::data::types::request::PositionsRequest;
    use std::sync::atomic::Ordering;

    let calibration_interval = Duration::from_secs(60); // 每 60 秒校准一次

    loop {
        tokio::time::sleep(calibration_interval).await;

        // 获取 trading wallet 地址
        let address =
            match crate::arb_strategy::clob_client::configured_trading_wallet_address().await {
                Ok(addr) => addr,
                Err(e) => {
                    debug!("校准跳过: {}", e);
                    continue;
                }
            };

        // 调用 Data API 获取持仓
        let data_client = DataClient::default();
        let request = PositionsRequest::builder().user(address).build();

        match data_client.positions(&request).await {
            Ok(positions) => {
                let mut synced_count = 0;
                let mut diff_count = 0;

                for pos in positions {
                    let asset_id = pos.asset.to_string();
                    let chain_balance: f64 = pos.size.to_string().parse().unwrap_or(0.0);

                    // 只同步有持仓的
                    if chain_balance > 0.01 {
                        let cached = state
                            .positions_cache
                            .get(&asset_id)
                            .map(|v| *v)
                            .unwrap_or(0.0);

                        // 检查是否有差异
                        if (cached - chain_balance).abs() > 0.01 {
                            diff_count += 1;
                            debug!(
                                "📊 持仓校准: {} 缓存={:.2} → 链上={:.2}",
                                &asset_id[..8.min(asset_id.len())],
                                cached,
                                chain_balance
                            );
                        }

                        state.positions_cache.insert(asset_id, chain_balance);
                        synced_count += 1;
                    }
                }

                // 更新最后同步时间
                state
                    .positions_last_sync
                    .store(chrono::Utc::now().timestamp_millis(), Ordering::SeqCst);

                if diff_count > 0 {
                    info!(
                        "📊 持仓校准完成: {} 个持仓, {} 个修正",
                        synced_count, diff_count
                    );
                } else {
                    debug!("📊 持仓校准完成: {} 个持仓, 无差异", synced_count);
                }
            }
            Err(e) => {
                warn!("⚠️ 持仓校准失败: {}", e);
            }
        }
    }
}

/// 从缓存查询持仓
///
/// 返回 (持仓数量, 缓存是否有效)
#[allow(dead_code)]
pub fn query_position_from_cache(state: &Arc<AppState>, token_id: &str) -> Option<f64> {
    state.positions_cache.get(token_id).map(|v| *v)
}

/// 获取 API credentials 和钱包地址
async fn get_credentials_and_address() -> Result<(Credentials, Address), String> {
    let credentials = crate::arb_strategy::clob_client::derive_l2_credentials().await?;
    let address = crate::arb_strategy::clob_client::configured_trading_wallet_address().await?;

    Ok((credentials, address))
}
