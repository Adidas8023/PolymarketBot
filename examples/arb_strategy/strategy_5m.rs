//! 5 分钟策略逻辑模块
//!
//! 与 15 分钟策略结构相同，但使用 5 分钟窗口。
//! 复用 trade.rs 的交易执行和 market.rs 的市场获取。

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::Duration;
use tokio::sync::RwLock;

use futures::future::join_all;

use crate::arb_strategy::clob_client::{self, submit_market_sell};
use crate::arb_strategy::config::{recalculate_all_stats, save_5m_stats, save_5m_trades};
use crate::arb_strategy::console::{self, ConsoleEvent, RedeemLogData};
use crate::arb_strategy::market::query_usdc_balance;
use crate::arb_strategy::state::AppState;
use crate::arb_strategy::strategy::{
    GammaEvent, calculate_dynamic_price_gap, deduct_balance_cache, is_reverse_strategy_mode,
    select_reverse_candidate,
};
use crate::arb_strategy::trade::{
    cancel_order, execute_real_sell, execute_real_sell_with_expiry, execute_real_trade,
    query_order_status_cached,
};
use crate::arb_strategy::types::{
    GapStatusUpdate, LogEvent, TradeEvent as TradeEventRecord, TrendTradeRecord, TrendTradeStatus,
};
use crate::arb_strategy::utils::get_current_5min_window_timestamp;
use crate::arb_strategy::wallet::auto_check_and_redeem;
use chrono::Timelike;

const WINDOW_SECS: i64 = 5 * 60;

static SETTLE_5M_RUNNING: AtomicBool = AtomicBool::new(false);
static REDEEM_5M_RUNNING: AtomicBool = AtomicBool::new(false);
static BALANCE_5M_UPDATING: AtomicBool = AtomicBool::new(false);
static CACHED_USDC_BALANCE_5M: LazyLock<RwLock<f64>> = LazyLock::new(|| RwLock::new(0.0));
static BALANCE_5M_CACHE_TIME: AtomicI64 = AtomicI64::new(0);
static BALANCE_5M_SUPPRESS_UNTIL: AtomicI64 = AtomicI64::new(0);

/// 扣减 5m 本地余额缓存（下单后立即生效，设置 10 秒抑制窗口）
async fn deduct_balance_cache_5m(amount: f64) {
    let mut balance = CACHED_USDC_BALANCE_5M.write().await;
    *balance = (*balance - amount).max(0.0);
    let suppress_ms = chrono::Utc::now().timestamp_millis() + 10_000;
    BALANCE_5M_SUPPRESS_UNTIL.store(suppress_ms, Ordering::SeqCst);
}

async fn get_cached_usdc_balance_5m(
    wallet_addr: &str,
    default_capital: f64,
    in_trigger_window: bool,
) -> f64 {
    let now = chrono::Utc::now().timestamp_millis();
    let cache_time = BALANCE_5M_CACHE_TIME.load(Ordering::SeqCst);
    let cache_age_ms = now - cache_time;
    let cache_ttl_ms = if in_trigger_window { 3_000 } else { 30_000 };

    if cache_age_ms < cache_ttl_ms {
        let balance = *CACHED_USDC_BALANCE_5M.read().await;
        if balance > 0.0 {
            return balance;
        }
    }

    if BALANCE_5M_UPDATING
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .is_ok()
    {
        let addr = wallet_addr.to_string();
        tokio::spawn(async move {
            if let Ok(balance) = query_usdc_balance(&addr).await {
                let suppress_until = BALANCE_5M_SUPPRESS_UNTIL.load(Ordering::SeqCst);
                let now_ms = chrono::Utc::now().timestamp_millis();
                if now_ms < suppress_until {
                    let cached = *CACHED_USDC_BALANCE_5M.read().await;
                    if balance < cached {
                        *CACHED_USDC_BALANCE_5M.write().await = balance;
                        BALANCE_5M_CACHE_TIME.store(now_ms, Ordering::SeqCst);
                    }
                } else {
                    *CACHED_USDC_BALANCE_5M.write().await = balance;
                    BALANCE_5M_CACHE_TIME.store(now_ms, Ordering::SeqCst);
                }
            }
            BALANCE_5M_UPDATING.store(false, Ordering::SeqCst);
        });
    }

    let cached = *CACHED_USDC_BALANCE_5M.read().await;
    if cached > 0.0 {
        cached
    } else {
        if default_capital > 0.0 {
            eprintln!("[5m] 未确认 pUSD 余额，真实交易本轮不下单");
        }
        0.0
    }
}

/// 查询 5 分钟市场的官方结算结果
pub async fn fetch_5m_official_outcome(token: &str, window_ts: i64) -> Option<String> {
    let prefix = match token {
        "BTC" => "btc-updown-5m",
        "ETH" => "eth-updown-5m",
        "SOL" => "sol-updown-5m",
        "XRP" => "xrp-updown-5m",
        _ => return None,
    };

    let slug = format!("{}-{}", prefix, window_ts);
    let url = format!("https://gamma-api.polymarket.com/events/slug/{}", slug);

    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());

    match client.get(&url).send().await {
        Ok(resp) if resp.status().is_success() => {
            if let Ok(event) = resp.json::<GammaEvent>().await {
                if let Some(markets) = event.markets {
                    if let Some(market) = markets.first() {
                        if let Some(prices) = &market.outcome_prices {
                            if let Ok(prices_arr) = serde_json::from_str::<Vec<String>>(prices) {
                                if prices_arr.len() >= 2 {
                                    let up_price: f64 = prices_arr[0].parse().unwrap_or(0.5);
                                    let down_price: f64 = prices_arr[1].parse().unwrap_or(0.5);
                                    if up_price > 0.95 && down_price < 0.05 {
                                        return Some("UP".to_owned());
                                    } else if down_price > 0.95 && up_price < 0.05 {
                                        return Some("DOWN".to_owned());
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        _ => {}
    }
    None
}

/// 检查并结算 5 分钟交易
async fn check_and_settle_5m_trades(state: &Arc<AppState>, current_window: i64) {
    let trend_config = state.trend_config_5m.read().await.clone();
    let reverse_config = state.reverse_config_5m.read().await.clone();
    let orderbook = state.latest_orderbook_5m.read().await.clone();
    let markets = state.markets_5m.read().await.clone();

    let mut trades = state.trend_trades_5m.write().await;
    let mut stats = state.strategy_stats_5m.write().await;

    for trade in trades.iter_mut() {
        if trade.status != TrendTradeStatus::Holding {
            continue;
        }
        if trade.window_timestamp > current_window {
            continue;
        }

        let config = if is_reverse_strategy_mode(&trade.strategy_mode) {
            &reverse_config
        } else {
            &trend_config
        };
        let auto_redeem_mode = config.sell_threshold >= 1.0;

        // ===== 买单 Pending 追踪（真实交易）=====
        if !trade.is_paper && trade.buy_pending {
            {
                let order_id = &trade.id;
                match query_order_status_cached(state, order_id).await {
                    Ok((status, matched_size, _original, _price)) => {
                        match status {
                            polymarket_client_sdk_v2::clob::types::OrderStatusType::Matched => {
                                trade.buy_pending = false;
                                if matched_size > trade.shares + 0.01 {
                                    trade.cost = matched_size * trade.buy_price;
                                    trade.shares = matched_size;
                                }
                            }
                            polymarket_client_sdk_v2::clob::types::OrderStatusType::Canceled => {
                                trade.buy_pending = false;
                                if trade.shares < 1.0 {
                                    trade.status = TrendTradeStatus::Lost;
                                    trade.profit = Some(0.0);
                                    trade.profit_pct = Some(0.0);
                                    trade.settled_at = Some(chrono::Utc::now().timestamp());
                                }
                            }
                            polymarket_client_sdk_v2::clob::types::OrderStatusType::Live => {
                                if matched_size > trade.shares + 0.01 {
                                    trade.shares = matched_size;
                                    trade.cost = matched_size * trade.buy_price;
                                }
                                // 5 分钟超时取消
                                let age = chrono::Utc::now().timestamp() - trade.created_at;
                                if age > 300 {
                                    match cancel_order(&trade.id).await {
                                        Ok(_) => {
                                            trade.buy_pending = false;
                                            if trade.shares < 1.0 {
                                                trade.status = TrendTradeStatus::Lost;
                                                trade.profit = Some(0.0);
                                                trade.profit_pct = Some(0.0);
                                                trade.settled_at =
                                                    Some(chrono::Utc::now().timestamp());
                                            }
                                        }
                                        Err(e) => {
                                            let _ = state.log_tx.send(LogEvent::error(
                                                format!(
                                                    "[5m] 取消超时买单失败: {} {}",
                                                    trade.token, trade.side
                                                ),
                                                Some(e),
                                            ));
                                        }
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                    Err(_) => continue,
                }
            }
            if trade.status != TrendTradeStatus::Holding {
                continue;
            }
        }

        // ===== 卖单 Pending 追踪（真实交易）=====
        if !trade.is_paper {
            if let Some(ref sell_order_id) = trade.pending_sell_order_id.clone() {
                match query_order_status_cached(state, sell_order_id).await {
                    Ok((status, matched_size, _original, order_price)) => match status {
                        polymarket_client_sdk_v2::clob::types::OrderStatusType::Matched => {
                            let actual_price = if order_price > 0.0 {
                                order_price
                            } else {
                                config.sell_threshold
                            };
                            let sell_value = matched_size * actual_price;
                            let sell_pnl = sell_value - trade.cost;
                            let total_profit = trade.realized_pnl + sell_pnl;
                            let partial_sold_shares: f64 = trade
                                .events
                                .iter()
                                .filter(|e| {
                                    e.event_type.contains("stop_loss")
                                        || e.event_type.contains("emergency")
                                })
                                .map(|e| e.shares)
                                .sum();
                            let original_cost =
                                (trade.shares + partial_sold_shares) * trade.buy_price;
                            let profit_pct = if original_cost > 0.0 {
                                total_profit / original_cost * 100.0
                            } else {
                                0.0
                            };
                            trade.sell_price = Some(actual_price);
                            trade.profit = Some(total_profit);
                            trade.profit_pct = Some(profit_pct);
                            trade.status = TrendTradeStatus::SoldAt99;
                            trade.pending_sell_order_id = None;
                            trade.settled_at = Some(chrono::Utc::now().timestamp());
                            stats.total_trades += 1;
                            stats.winning_trades += 1;
                            stats.total_invested += original_cost;
                            stats.total_profit += total_profit;
                        }
                        polymarket_client_sdk_v2::clob::types::OrderStatusType::Canceled => {
                            trade.pending_sell_order_id = None;
                            trade.pending_sell_created_at = None;
                        }
                        polymarket_client_sdk_v2::clob::types::OrderStatusType::Live => {
                            if let Some(created_at) = trade.pending_sell_created_at {
                                let age = chrono::Utc::now().timestamp() - created_at;
                                if age > 120 {
                                    match cancel_order(sell_order_id).await {
                                        Ok(_) => {
                                            trade.pending_sell_order_id = None;
                                            trade.pending_sell_created_at = None;
                                        }
                                        Err(e) => {
                                            let _ = state.log_tx.send(LogEvent::error(
                                                format!(
                                                    "[5m] 取消超时卖单失败: {} {}",
                                                    trade.token, trade.side
                                                ),
                                                Some(e),
                                            ));
                                            continue;
                                        }
                                    }
                                } else {
                                    continue;
                                }
                            } else {
                                continue;
                            }
                        }
                        _ => continue,
                    },
                    Err(_) => continue,
                }
                if trade.status != TrendTradeStatus::Holding {
                    continue;
                }
            }
        }

        let current_price = orderbook
            .get(&trade.token)
            .and_then(|b| b.get(&trade.side))
            .and_then(|b| b.best_bid)
            .unwrap_or(0.0);

        let token_id = if !trade.asset.is_empty() {
            Some(trade.asset.clone())
        } else {
            markets.get(&trade.token).map(|m| {
                if trade.side == "UP" {
                    m.up_token_id.clone()
                } else {
                    m.down_token_id.clone()
                }
            })
        };

        // ===== 止损检查 =====
        if trade.window_timestamp == current_window
            && config.stop_loss_pct > 0.0
            && current_price > 0.0
            && trade.pending_sell_order_id.is_none()
        {
            let price_drop = (trade.buy_price - current_price) / trade.buy_price;
            let mut confirmations = state.stop_loss_confirmations_5m.write().await;
            let confirm_count = confirmations.entry(trade.id.clone()).or_insert(0);

            if price_drop >= config.stop_loss_pct {
                *confirm_count += 1;
                if *confirm_count < config.stop_loss_confirm_count {
                    drop(confirmations);
                    continue;
                }
                confirmations.remove(&trade.id);
                drop(confirmations);

                if trade.is_paper {
                    // 模拟止损
                    let buffer_ratio = 1.0 - (config.stop_loss_price_buffer_bps as f64 / 10000.0);
                    let actual_sell_price = (current_price * buffer_ratio).max(0.01);
                    let sell_value = trade.shares * actual_sell_price;
                    let profit = sell_value - trade.cost;
                    let profit_pct = if trade.cost > 0.0 {
                        profit / trade.cost * 100.0
                    } else {
                        0.0
                    };
                    trade.sell_price = Some(actual_sell_price);
                    trade.profit = Some(profit);
                    trade.profit_pct = Some(profit_pct);
                    trade.status = TrendTradeStatus::StopLoss;
                    trade.settled_at = Some(chrono::Utc::now().timestamp());
                    stats.total_trades += 1;
                    stats.losing_trades += 1;
                    stats.total_invested += trade.cost;
                    stats.total_profit += profit;
                } else if let Some(ref tid) = token_id {
                    // 真实止损前检查链上余额和 redeemable 状态
                    let (bal, is_redeemable) =
                        match crate::arb_strategy::trade::query_token_balance(tid).await {
                            Ok(r) => r,
                            Err(_) => (trade.shares, false),
                        };
                    if is_redeemable {
                        let _ = state.log_tx.send(LogEvent::info(
                            format!("[5m] {} {} 已可 Redeem，跳过止损", trade.token, trade.side),
                            None,
                        ));
                        continue;
                    }
                    let sell_shares = bal.min(trade.shares);
                    if sell_shares <= 0.0 {
                        let _ = state.log_tx.send(LogEvent::warning(
                            format!("[5m] {} {} 止损失败: 可卖数量为 0", trade.token, trade.side),
                            None,
                        ));
                        continue;
                    }
                    trade.shares = sell_shares;

                    // 真实止损：市价卖出
                    if config.stop_loss_use_market {
                        let _ = clob_client::sync_conditional_balance(tid).await;
                        let sell_shares_str = format!("{:.2}", sell_shares);
                        let sell_shares_dec =
                            rust_decimal::Decimal::from_str_exact(&sell_shares_str)
                                .unwrap_or_default();
                        match submit_market_sell(tid, sell_shares_dec).await {
                            Ok(result) => {
                                let filled_shares: f64 =
                                    result.making_amount.to_string().parse().unwrap_or(0.0);
                                let filled_amount: f64 =
                                    result.taking_amount.to_string().parse().unwrap_or(0.0);
                                if filled_shares > 0.01 {
                                    let actual_price = filled_amount / filled_shares;
                                    let remaining_shares = trade.shares - filled_shares;

                                    trade.events.push(TradeEventRecord {
                                        event_type: "stop_loss_market".to_string(),
                                        shares: filled_shares,
                                        price: actual_price,
                                        pnl: filled_amount - (filled_shares * trade.buy_price),
                                        timestamp: chrono::Utc::now().timestamp(),
                                        order_id: None,
                                        tx_hash: None,
                                    });

                                    if remaining_shares > 0.5 {
                                        // 部分成交：保持 Holding，缩减 shares/cost，记录已实现亏损
                                        let partial_cost = if trade.shares > 0.0 {
                                            trade.cost * (filled_shares / trade.shares)
                                        } else {
                                            0.0
                                        };
                                        let partial_pnl = filled_amount - partial_cost;
                                        trade.realized_pnl += partial_pnl;
                                        trade.shares = remaining_shares;
                                        trade.cost -= partial_cost;
                                        let _ = state.log_tx.send(LogEvent::error(
                                            format!(
                                                "[5m] 🛑 部分止损 {} {} {:.2}/{:.2}股 @ {:.1}¢",
                                                trade.token,
                                                trade.side,
                                                filled_shares,
                                                filled_shares + remaining_shares,
                                                actual_price * 100.0
                                            ),
                                            Some(format!(
                                                "残余 {:.2}股，等待下次止损",
                                                remaining_shares
                                            )),
                                        ));
                                    } else {
                                        // 全部成交（或残余可忽略）
                                        let profit =
                                            filled_amount - trade.cost + trade.realized_pnl;
                                        let partial_sold_shares: f64 = trade
                                            .events
                                            .iter()
                                            .filter(|e| {
                                                e.event_type.contains("stop_loss")
                                                    || e.event_type.contains("emergency")
                                            })
                                            .map(|e| e.shares)
                                            .sum();
                                        let original_cost =
                                            (trade.shares + partial_sold_shares) * trade.buy_price;
                                        let profit_pct = if original_cost > 0.0 {
                                            profit / original_cost * 100.0
                                        } else {
                                            0.0
                                        };
                                        trade.sell_price = Some(actual_price);
                                        trade.profit = Some(profit);
                                        trade.profit_pct = Some(profit_pct);
                                        trade.status = TrendTradeStatus::StopLoss;
                                        trade.settled_at = Some(chrono::Utc::now().timestamp());
                                        let _ = state.log_tx.send(LogEvent::error(
                                            format!(
                                                "[5m] 🛑 止损 {} {} @ {:.1}¢",
                                                trade.token,
                                                trade.side,
                                                actual_price * 100.0
                                            ),
                                            Some(format!("亏损 ${:.2}", profit.abs())),
                                        ));
                                        stats.total_trades += 1;
                                        stats.losing_trades += 1;
                                        stats.total_invested += original_cost;
                                        stats.total_profit += profit;
                                    }
                                }
                            }
                            Err(e) => {
                                let _ = state.log_tx.send(LogEvent::error(
                                    format!("[5m] ⚠️ 止损失败 {} {}", trade.token, trade.side),
                                    Some(e),
                                ));
                            }
                        }
                    } else {
                        // 限价止损
                        let buffer_ratio =
                            1.0 - (config.stop_loss_price_buffer_bps as f64 / 10000.0);
                        let stop_price = (current_price * buffer_ratio).max(0.01);
                        match execute_real_sell_with_expiry(tid, trade.shares, stop_price, Some(2))
                            .await
                        {
                            Ok(order_id) => {
                                trade.pending_sell_order_id = Some(order_id);
                                trade.pending_sell_created_at =
                                    Some(chrono::Utc::now().timestamp());
                            }
                            Err(e) => {
                                let _ = state.log_tx.send(LogEvent::error(
                                    format!("[5m] ⚠️ 限价止损失败 {} {}", trade.token, trade.side),
                                    Some(e),
                                ));
                            }
                        }
                    }
                }
                continue;
            } else {
                if *confirm_count > 0 {
                    *confirm_count = 0;
                }
                drop(confirmations);
            }
        }

        // ===== 卖出检查 =====
        if !auto_redeem_mode
            && trade.window_timestamp == current_window
            && current_price >= config.sell_threshold
            && trade.pending_sell_order_id.is_none()
        {
            if trade.is_paper {
                let sell_value = trade.shares * current_price;
                let sell_pnl = sell_value - trade.cost;
                let total_profit = trade.realized_pnl + sell_pnl;
                let partial_sold_shares: f64 = trade
                    .events
                    .iter()
                    .filter(|e| {
                        e.event_type.contains("stop_loss") || e.event_type.contains("emergency")
                    })
                    .map(|e| e.shares)
                    .sum();
                let original_cost = (trade.shares + partial_sold_shares) * trade.buy_price;
                let profit_pct = if original_cost > 0.0 {
                    total_profit / original_cost * 100.0
                } else {
                    0.0
                };
                trade.sell_price = Some(current_price);
                trade.profit = Some(total_profit);
                trade.profit_pct = Some(profit_pct);
                trade.status = TrendTradeStatus::SoldAt99;
                trade.settled_at = Some(chrono::Utc::now().timestamp());
                let _ = state.log_tx.send(LogEvent::success(
                    format!("[5m] 🎭 卖出 {} {}", trade.token, trade.side),
                    Some(format!(
                        "@ {:.0}¢, ${:.2}",
                        current_price * 100.0,
                        total_profit
                    )),
                ));
                stats.total_trades += 1;
                stats.winning_trades += 1;
                stats.total_invested += original_cost;
                stats.total_profit += total_profit;
            } else if let Some(ref tid) = token_id {
                // 真实卖出
                match execute_real_sell(tid, trade.shares, current_price).await {
                    Ok(order_id) => {
                        trade.pending_sell_order_id = Some(order_id);
                        trade.pending_sell_created_at = Some(chrono::Utc::now().timestamp());
                        let _ = state.log_tx.send(LogEvent::success(
                            format!(
                                "[5m] 📤 挂卖 {} {} @ {:.0}¢",
                                trade.token,
                                trade.side,
                                current_price * 100.0
                            ),
                            None,
                        ));
                    }
                    Err(e) => {
                        let _ = state.log_tx.send(LogEvent::error(
                            format!("[5m] ⚠️ 卖出失败 {} {}", trade.token, trade.side),
                            Some(e),
                        ));
                    }
                }
            }
        }
        // ===== 紧急出清（窗口剩余 ≤ 30 秒）=====
        else if !auto_redeem_mode && trade.window_timestamp == current_window && !trade.is_paper {
            let now = chrono::Utc::now().timestamp();
            let secs_left = (trade.window_timestamp + WINDOW_SECS) - now;
            if secs_left <= 30 && secs_left > 0 {
                if let Some(ref sell_order_id) = trade.pending_sell_order_id.clone() {
                    if let Err(e) = cancel_order(sell_order_id).await {
                        let _ = state.log_tx.send(LogEvent::error(
                            format!("[5m] 紧急出清取消挂单失败: {} {}", trade.token, trade.side),
                            Some(e),
                        ));
                    }
                    trade.pending_sell_order_id = None;
                    trade.pending_sell_created_at = None;
                }
                if let Some(ref tid) = token_id {
                    let _ = clob_client::sync_conditional_balance(tid).await;
                    let sell_shares_str = format!("{:.2}", trade.shares);
                    let sell_shares_dec =
                        rust_decimal::Decimal::from_str_exact(&sell_shares_str).unwrap_or_default();
                    if let Ok(result) = submit_market_sell(tid, sell_shares_dec).await {
                        let filled_shares: f64 =
                            result.making_amount.to_string().parse().unwrap_or(0.0);
                        let filled_amount: f64 =
                            result.taking_amount.to_string().parse().unwrap_or(0.0);
                        if filled_shares > 0.01 {
                            let actual_price = filled_amount / filled_shares;
                            let remaining = trade.shares - filled_shares;

                            if remaining > 0.5 {
                                // 部分成交：记录已实现盈亏，保持 Holding 等待结算
                                let partial_cost = if trade.shares > 0.0 {
                                    trade.cost * (filled_shares / trade.shares)
                                } else {
                                    0.0
                                };
                                let partial_pnl = filled_amount - partial_cost;
                                trade.realized_pnl += partial_pnl;
                                trade.cost -= partial_cost;
                                trade.shares = remaining;
                                trade.events.push(TradeEventRecord {
                                    event_type: "emergency_partial_sell".to_string(),
                                    shares: filled_shares,
                                    price: actual_price,
                                    pnl: partial_pnl,
                                    timestamp: chrono::Utc::now().timestamp(),
                                    order_id: None,
                                    tx_hash: None,
                                });
                                let _ = state.log_tx.send(LogEvent::warning(
                                    format!(
                                        "[5m] ⚡ 紧急出清部分成交 {} {} {:.2}/{:.2}股",
                                        trade.token,
                                        trade.side,
                                        filled_shares,
                                        filled_shares + remaining
                                    ),
                                    Some(format!("残余 {:.2} 股等待结算", remaining)),
                                ));
                            } else {
                                // 全部成交（或残余可忽略）
                                let sell_pnl = filled_amount - trade.cost;
                                let total_profit = trade.realized_pnl + sell_pnl;
                                let partial_sold_shares: f64 = trade
                                    .events
                                    .iter()
                                    .filter(|e| {
                                        e.event_type.contains("stop_loss")
                                            || e.event_type.contains("emergency")
                                    })
                                    .map(|e| e.shares)
                                    .sum();
                                let original_cost =
                                    (trade.shares + partial_sold_shares) * trade.buy_price;
                                let profit_pct = if original_cost > 0.0 {
                                    total_profit / original_cost * 100.0
                                } else {
                                    0.0
                                };
                                trade.sell_price = Some(actual_price);
                                trade.profit = Some(total_profit);
                                trade.profit_pct = Some(profit_pct);
                                trade.status = TrendTradeStatus::SoldAt99;
                                trade.settled_at = Some(chrono::Utc::now().timestamp());
                                stats.total_trades += 1;
                                if total_profit > 0.0 {
                                    stats.winning_trades += 1;
                                } else {
                                    stats.losing_trades += 1;
                                }
                                stats.total_invested += original_cost;
                                stats.total_profit += total_profit;
                                let _ = state.log_tx.send(LogEvent::success(
                                    format!(
                                        "[5m] ⚡ 紧急出清 {} {} @ {:.1}¢",
                                        trade.token,
                                        trade.side,
                                        actual_price * 100.0
                                    ),
                                    Some(format!("盈亏 ${:.2}", total_profit)),
                                ));
                            }
                        }
                    }
                }
            }
        }
        // ===== 窗口结束结算 =====
        else if trade.window_timestamp < current_window {
            let official_winner =
                fetch_5m_official_outcome(&trade.token, trade.window_timestamp).await;
            let won = match &official_winner {
                Some(winner) => winner == &trade.side,
                None => continue,
            };

            if won {
                let settle_value = trade.shares * 1.0;
                let settle_pnl = settle_value - trade.cost;
                let total_pnl = trade.realized_pnl + settle_pnl;
                let partial_sold_shares: f64 = trade
                    .events
                    .iter()
                    .filter(|e| {
                        e.event_type.contains("stop_loss") || e.event_type.contains("emergency")
                    })
                    .map(|e| e.shares)
                    .sum();
                let original_cost = (trade.shares + partial_sold_shares) * trade.buy_price;
                let profit_pct = if original_cost > 0.0 {
                    total_pnl / original_cost * 100.0
                } else {
                    0.0
                };
                trade.sell_price = Some(1.0);
                trade.profit = Some(total_pnl);
                trade.profit_pct = Some(profit_pct);
                trade.status = if trade.realized_pnl != 0.0 {
                    TrendTradeStatus::PartialStopLossWon
                } else {
                    TrendTradeStatus::Won
                };
                trade.settled_at = Some(chrono::Utc::now().timestamp());
                let _ = state.log_tx.send(LogEvent::trade(
                    "🏆",
                    format!("[5m] {} {} 赢!", trade.token, trade.side),
                    Some(format!("利润 ${:.2}", total_pnl)),
                ));
                stats.total_trades += 1;
                stats.winning_trades += 1;
                stats.total_invested += original_cost;
                stats.total_profit += total_pnl;
            } else {
                let settle_pnl = -trade.cost;
                let total_pnl = trade.realized_pnl + settle_pnl;
                let partial_sold_shares: f64 = trade
                    .events
                    .iter()
                    .filter(|e| {
                        e.event_type.contains("stop_loss") || e.event_type.contains("emergency")
                    })
                    .map(|e| e.shares)
                    .sum();
                let original_cost = (trade.shares + partial_sold_shares) * trade.buy_price;
                let profit_pct = if original_cost > 0.0 {
                    total_pnl / original_cost * 100.0
                } else {
                    -100.0
                };
                trade.sell_price = Some(0.0);
                trade.profit = Some(total_pnl);
                trade.profit_pct = Some(profit_pct);
                trade.status = if trade.realized_pnl != 0.0 {
                    TrendTradeStatus::PartialStopLossLost
                } else {
                    TrendTradeStatus::Lost
                };
                trade.settled_at = Some(chrono::Utc::now().timestamp());
                let _ = state.log_tx.send(LogEvent::error(
                    format!("[5m] {} {} 输", trade.token, trade.side),
                    Some(format!("亏损 ${:.2}", total_pnl.abs())),
                ));
                stats.total_trades += 1;
                stats.losing_trades += 1;
                stats.total_invested += original_cost;
                stats.total_profit += total_pnl;
            }
        }
    }

    // 从交易记录全量重算统计（唯一真相来源）
    *stats = recalculate_all_stats(&trades);
    let _ = save_5m_trades(&trades);
    let _ = save_5m_stats(&*stats);
}

async fn process_reverse_entries_5m(
    state: &Arc<AppState>,
    current_window: i64,
    window_end: i64,
    seconds_left: i64,
    config: &crate::arb_strategy::config::TrendStrategyConfig,
    current_prices: &HashMap<String, f64>,
    price_to_beat: &HashMap<String, f64>,
    invested_tokens: &mut HashMap<i64, Vec<String>>,
    invested_amount: &mut HashMap<i64, f64>,
    buy_confirmations: &mut HashMap<String, u32>,
    cooldowns: &mut HashMap<String, i64>,
) {
    if !config.enabled {
        return;
    }

    let min_left = config.reverse_min_seconds_left as i64;
    let max_left = config.reverse_max_seconds_left as i64;
    if seconds_left < min_left || seconds_left > max_left {
        return;
    }

    if !config.disabled_hours_utc.is_empty() {
        let current_hour = chrono::Utc::now().hour();
        if config.disabled_hours_utc.contains(&current_hour) {
            return;
        }
    }

    let already_invested = invested_tokens.entry(current_window).or_default();
    let used_capital = invested_amount.entry(current_window).or_insert(0.0);

    let total_available = if config.use_all_balance {
        if config.paper_trading {
            let stats = state.strategy_stats_5m.read().await;
            (config.total_capital + stats.total_profit).max(0.0)
        } else {
            let wallet_addr = state.wallet_address.read().await.clone();
            if let Some(addr) = wallet_addr {
                get_cached_usdc_balance_5m(&addr, config.total_capital, true).await
            } else {
                let _ = state.log_tx.send(LogEvent::warning(
                    "[5m] 未获取交易钱包地址，真实交易本轮不下单".to_string(),
                    None,
                ));
                0.0
            }
        }
    } else {
        config.total_capital
    };

    let remaining_capital = total_available - *used_capital;
    if remaining_capital <= 0.0 {
        return;
    }

    let orderbook = state.latest_orderbook_5m.read().await.clone();
    let markets = state.markets_5m.read().await.clone();
    let use_bid_price = config.limit_price_mode == "bid";
    let now_ts = chrono::Utc::now().timestamp();

    let mut opportunities: Vec<(String, String, String, f64)> = Vec::new();
    for token in ["BTC", "ETH", "SOL", "XRP"] {
        if config.disabled_tokens.iter().any(|t| t == token) {
            continue;
        }
        if already_invested.contains(&token.to_owned()) {
            continue;
        }
        if let Some(last_ts) = cooldowns.get(token) {
            if now_ts - *last_ts < config.reverse_cooldown_secs as i64 {
                continue;
            }
        }

        let Some(token_books) = orderbook.get(token) else {
            buy_confirmations.remove(token);
            continue;
        };

        let up_book = token_books.get("UP");
        let down_book = token_books.get("DOWN");
        let (up_price, down_price) = if use_bid_price {
            (
                up_book.and_then(|b| b.best_bid).unwrap_or(0.0),
                down_book.and_then(|b| b.best_bid).unwrap_or(0.0),
            )
        } else {
            (
                up_book.and_then(|b| b.best_ask).unwrap_or(0.0),
                down_book.and_then(|b| b.best_ask).unwrap_or(0.0),
            )
        };
        let up_has_asks = up_book.and_then(|b| b.best_ask).unwrap_or(0.0) > 0.0;
        let down_has_asks = down_book.and_then(|b| b.best_ask).unwrap_or(0.0) > 0.0;
        let current_chainlink = *current_prices.get(token).unwrap_or(&0.0);
        let ptb = *price_to_beat.get(token).unwrap_or(&0.0);

        let candidate = select_reverse_candidate(
            up_price,
            down_price,
            up_has_asks,
            down_has_asks,
            current_chainlink,
            ptb,
            config.buy_threshold,
            config.max_buy_price,
            config.reverse_gap_max,
        );

        match candidate {
            Some((signal_side, exec_side, exec_price)) => {
                let count = buy_confirmations.entry(token.to_string()).or_insert(0);
                *count += 1;
                if *count >= config.buy_confirm_count.max(1) {
                    opportunities.push((
                        token.to_owned(),
                        signal_side.to_owned(),
                        exec_side.to_owned(),
                        exec_price,
                    ));
                }
            }
            None => {
                buy_confirmations.remove(token);
            }
        }
    }

    if opportunities.is_empty() {
        return;
    }

    opportunities.sort_by(|a, b| a.3.partial_cmp(&b.3).unwrap_or(std::cmp::Ordering::Equal));
    let max_orders = config.reverse_max_orders_per_window.max(1) as usize;
    if opportunities.len() > max_orders {
        opportunities.truncate(max_orders);
    }

    let window_cap = if config.max_window_capital > 0.0 {
        remaining_capital.min(config.max_window_capital)
    } else {
        remaining_capital
    };
    let window_end_time = chrono::DateTime::from_timestamp(window_end, 0)
        .map(|dt| dt.format("%H:%M UTC").to_string())
        .unwrap_or_default();
    let mut remaining_window_cap = window_cap;

    for (token, signal_side, exec_side, price) in opportunities {
        if remaining_window_cap < 1.0 {
            break;
        }

        let Some(market) = markets.get(token.as_str()).cloned() else {
            continue;
        };
        let market_window = market
            .event_start_timestamp
            .map(|ts| ts / 1000)
            .unwrap_or(0);
        if market_window != current_window {
            continue;
        }

        let mut trade_amount = config.reverse_bet_amount.min(remaining_window_cap);
        if config.max_position_size > 0.0 {
            trade_amount = trade_amount.min(config.max_position_size);
        }
        trade_amount = (trade_amount * 100.0).floor() / 100.0;
        if trade_amount < 1.0 {
            continue;
        }

        let expected_shares = (trade_amount / price * 100.0).floor() / 100.0;
        if expected_shares < 1.0 {
            continue;
        }

        let asset_id = if exec_side == "UP" {
            market.up_token_id.clone()
        } else {
            market.down_token_id.clone()
        };
        let log_title = format!(
            "[5m 反转] {} 顺势{} -> 反手买{} @ {:.0}¢",
            token,
            signal_side,
            exec_side,
            price * 100.0
        );

        if config.paper_trading {
            let trade = TrendTradeRecord {
                id: uuid::Uuid::new_v4().to_string(),
                token: token.clone(),
                side: exec_side.clone(),
                strategy_mode: "reverse".to_string(),
                signal_side: Some(signal_side.clone()),
                window_timestamp: current_window,
                buy_price: price,
                sell_price: None,
                shares: expected_shares,
                cost: trade_amount,
                profit: None,
                profit_pct: None,
                status: TrendTradeStatus::Holding,
                is_paper: true,
                created_at: now_ts,
                settled_at: None,
                window_end_time: window_end_time.clone(),
                event_slug: market.slug.clone(),
                asset: asset_id,
                buy_pending: false,
                pending_sell_order_id: None,
                pending_sell_created_at: None,
                tx_hashes: Vec::new(),
                events: Vec::new(),
                realized_pnl: 0.0,
                original_shares: expected_shares,
                pending_shares: 0.0,
            };

            let _ = state.log_tx.send(LogEvent::trade(
                "🎯",
                log_title.clone(),
                Some(format!(
                    "模拟下单 ${:.2} -> {:.2} shares",
                    trade_amount, expected_shares
                )),
            ));

            {
                let mut trades = state.trend_trades_5m.write().await;
                trades.push(trade.clone());
                let _ = save_5m_trades(&trades);
            }
            let _ = state.trend_trade_5m_tx.send(trade);

            already_invested.push(token.clone());
            *used_capital += trade_amount;
            remaining_window_cap -= trade_amount;
            cooldowns.insert(token.clone(), now_ts);
            buy_confirmations.remove(&token);
            continue;
        }

        match execute_real_trade(
            &market,
            &exec_side,
            trade_amount,
            &config.order_type,
            Some(price),
        )
        .await
        {
            Ok(trade_result) => {
                use polymarket_client_sdk_v2::clob::types::OrderStatusType;

                let is_live = matches!(trade_result.status, OrderStatusType::Live);
                let mut actual_shares = trade_result.filled_shares;
                let mut actual_cost = if trade_result.filled_amount > 0.01 {
                    trade_result.filled_amount
                } else {
                    actual_shares * price
                };

                if is_live && actual_shares < 0.01 {
                    actual_shares = expected_shares;
                    actual_cost = trade_amount;
                }

                if actual_shares < 1.0 {
                    continue;
                }

                let pending_shares = if actual_shares < expected_shares * 0.99 {
                    expected_shares - actual_shares
                } else {
                    0.0
                };
                let should_track_pending = is_live || pending_shares > 0.5;
                let avg_price = if actual_shares > 0.0 {
                    actual_cost / actual_shares
                } else {
                    price
                };

                clob_client::deduct_usdc_cache(actual_cost).await;
                deduct_balance_cache_5m(actual_cost).await;
                deduct_balance_cache(actual_cost).await;

                let trade = TrendTradeRecord {
                    id: trade_result.order_id.clone(),
                    token: token.clone(),
                    side: exec_side.clone(),
                    strategy_mode: "reverse".to_string(),
                    signal_side: Some(signal_side.clone()),
                    window_timestamp: current_window,
                    buy_price: avg_price,
                    sell_price: None,
                    shares: actual_shares,
                    cost: actual_cost,
                    profit: None,
                    profit_pct: None,
                    status: TrendTradeStatus::Holding,
                    is_paper: false,
                    created_at: now_ts,
                    settled_at: None,
                    window_end_time: window_end_time.clone(),
                    event_slug: market.slug.clone(),
                    asset: asset_id.clone(),
                    buy_pending: should_track_pending,
                    pending_sell_order_id: None,
                    pending_sell_created_at: None,
                    tx_hashes: trade_result.transaction_hashes.clone(),
                    events: Vec::new(),
                    realized_pnl: 0.0,
                    original_shares: expected_shares,
                    pending_shares,
                };

                let _ = state.log_tx.send(LogEvent::trade(
                    "🎯",
                    log_title.clone(),
                    Some(format!(
                        "真实下单 ${:.2} -> {:.2} shares",
                        actual_cost, actual_shares
                    )),
                ));

                {
                    let mut trades = state.trend_trades_5m.write().await;
                    trades.push(trade.clone());
                    let _ = save_5m_trades(&trades);
                }
                let _ = state.trend_trade_5m_tx.send(trade);

                already_invested.push(token.clone());
                *used_capital += actual_cost;
                remaining_window_cap -= actual_cost;
                cooldowns.insert(token.clone(), now_ts);
                buy_confirmations.remove(&token);

                let tid = asset_id;
                tokio::spawn(async move {
                    clob_client::invalidate_usdc_cache().await;
                    tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
                    let _ = clob_client::sync_conditional_balance(&tid).await;
                });
            }
            Err(e) => {
                let _ = state.log_tx.send(LogEvent::error(
                    format!("[5m 反转] {} 下单失败", token),
                    Some(e),
                ));
            }
        }
    }
}

/// 启动 5 分钟趋势策略监控
pub async fn start_5min_strategy_monitor(state: Arc<AppState>) {
    tracing::info!("[5m] 📈 启动 5 分钟趋势策略监控...");

    let mut invested_tokens: HashMap<i64, Vec<String>> = HashMap::new();
    let mut invested_amount: HashMap<i64, f64> = HashMap::new();
    let mut reverse_invested_tokens: HashMap<i64, Vec<String>> = HashMap::new();
    let mut reverse_invested_amount: HashMap<i64, f64> = HashMap::new();

    // 从持久化的 trades 恢复 invested_tokens 状态
    {
        let trades = state.trend_trades_5m.read().await;
        for trade in trades.iter() {
            if trade.status == TrendTradeStatus::Holding {
                let (tokens_map, amount_map) = if is_reverse_strategy_mode(&trade.strategy_mode) {
                    (&mut reverse_invested_tokens, &mut reverse_invested_amount)
                } else {
                    (&mut invested_tokens, &mut invested_amount)
                };
                let tokens = tokens_map.entry(trade.window_timestamp).or_default();
                if !tokens.contains(&trade.token) {
                    tokens.push(trade.token.clone());
                }
                let amount = amount_map.entry(trade.window_timestamp).or_insert(0.0);
                *amount += trade.cost;
            }
        }
    }

    let mut last_window_for_reset: i64 = 0;

    // 买入确认计数器：token -> 连续满足买入条件的次数
    let mut buy_confirmations: HashMap<String, u32> = HashMap::new();
    let mut reverse_buy_confirmations: HashMap<String, u32> = HashMap::new();
    let mut reverse_cooldowns: HashMap<String, i64> = HashMap::new();

    // Redeem 检查状态：记录每个窗口的检查次数
    let mut redeem_check_state: HashMap<i64, u8> = HashMap::new();

    loop {
        tokio::time::sleep(Duration::from_millis(100)).await;

        let config = state.trend_config_5m.read().await.clone();
        let reverse_config = state.reverse_config_5m.read().await.clone();

        let current_window = get_current_5min_window_timestamp();
        let now = chrono::Utc::now().timestamp();
        let window_end = current_window + WINDOW_SECS;
        let seconds_left = window_end - now;
        let trigger_seconds = config.trigger_minutes_left as i64 * 60;

        // 窗口切换：重置买入确认计数器
        if current_window != last_window_for_reset {
            last_window_for_reset = current_window;
            buy_confirmations.clear();
            reverse_buy_confirmations.clear();
            reverse_cooldowns.clear();
        }

        // 结算检查
        if SETTLE_5M_RUNNING
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            let state_clone = state.clone();
            tokio::spawn(async move {
                check_and_settle_5m_trades(&state_clone, current_window).await;
                SETTLE_5M_RUNNING.store(false, Ordering::SeqCst);
            });
        }

        // === Redeem 自动检查逻辑（异步执行，不阻塞主循环）===
        let time_in_window = now - current_window;
        let redeem_interval_secs = config.redeem_interval_minutes as i64 * 60;
        let check_count = *redeem_check_state.get(&current_window).unwrap_or(&0);

        let first_check_time = redeem_interval_secs;
        let second_check_time = 2 * redeem_interval_secs;
        let third_check_time = 3 * redeem_interval_secs;

        let should_redeem = (check_count == 0
            && time_in_window >= first_check_time
            && time_in_window < first_check_time + 30)
            || (check_count == 1
                && time_in_window >= second_check_time
                && time_in_window < second_check_time + 30)
            || (check_count == 2
                && time_in_window >= third_check_time
                && time_in_window < third_check_time + 30);

        if should_redeem
            && REDEEM_5M_RUNNING
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            let new_count = check_count + 1;
            redeem_check_state.insert(current_window, new_count);

            tokio::spawn(async move {
                console::log_info(format!("[5m] 🔍 Redeem 检查 #{}", new_count));
                let (positions, redeemed, value) = auto_check_and_redeem().await;

                console::console_log(ConsoleEvent::Redeem(RedeemLogData {
                    positions,
                    redeemed,
                    value,
                }));

                REDEEM_5M_RUNNING.store(false, Ordering::SeqCst);
            });
        }

        // 清理旧的检查记录（只保留最近 3 个窗口）
        let oldest_to_keep = current_window - 3 * WINDOW_SECS;
        redeem_check_state.retain(|&window, _| window >= oldest_to_keep);

        // 广播价格差距到前端
        let price_to_beat = state.price_to_beat_5m.read().await.clone();
        let current_prices = state.current_prices.read().await.clone();
        let current_gap_threshold =
            calculate_dynamic_price_gap(&config, seconds_left.max(0) as u64);

        process_reverse_entries_5m(
            &state,
            current_window,
            window_end,
            seconds_left,
            &reverse_config,
            &current_prices,
            &price_to_beat,
            &mut reverse_invested_tokens,
            &mut reverse_invested_amount,
            &mut reverse_buy_confirmations,
            &mut reverse_cooldowns,
        )
        .await;

        for token in ["BTC", "ETH", "SOL", "XRP"] {
            if config.disabled_tokens.iter().any(|t| t == token) {
                continue;
            }
            if let (Some(&ptb), Some(&current)) =
                (price_to_beat.get(token), current_prices.get(token))
            {
                let price_gap = if ptb > 0.0 {
                    (current - ptb).abs() / ptb
                } else {
                    0.0
                };
                let is_up = current > ptb;
                let side = if is_up { "UP" } else { "DOWN" };
                let is_qualified = price_gap >= current_gap_threshold;

                if config.price_gap_dynamic {
                    let gap_status = GapStatusUpdate {
                        token: format!("5m_{}", token),
                        current_threshold: current_gap_threshold,
                        actual_gap: price_gap,
                        is_qualified,
                        direction_correct: true,
                        side: side.to_string(),
                        seconds_left,
                        timestamp: chrono::Utc::now().timestamp_millis(),
                    };
                    let _ = state.gap_status_tx.send(gap_status);
                }
            }
        }

        if !config.enabled {
            continue;
        }

        if seconds_left > trigger_seconds {
            continue;
        }

        let already_invested = invested_tokens.entry(current_window).or_default();
        let used_capital = invested_amount.entry(current_window).or_insert(0.0);

        let in_trigger_window = seconds_left <= trigger_seconds;
        let total_available = if config.use_all_balance {
            if config.paper_trading {
                let stats = state.strategy_stats_5m.read().await;
                (config.total_capital + stats.total_profit).max(0.0)
            } else {
                let wallet_addr = state.wallet_address.read().await.clone();
                if let Some(addr) = wallet_addr {
                    get_cached_usdc_balance_5m(&addr, config.total_capital, in_trigger_window).await
                } else {
                    config.total_capital
                }
            }
        } else {
            config.total_capital
        };

        let remaining_capital = total_available - *used_capital;
        if remaining_capital <= 0.0 {
            continue;
        }

        let orderbook = state.latest_orderbook_5m.read().await.clone();
        let mut opportunities: Vec<(String, String, f64)> = Vec::new();
        let gap_enabled = current_gap_threshold > 0.0 || config.price_gap_dynamic;

        for token in ["BTC", "ETH", "SOL", "XRP"] {
            if config.disabled_tokens.iter().any(|t| t == token) {
                continue;
            }
            if already_invested.contains(&token.to_owned()) {
                continue;
            }

            if let Some(token_books) = orderbook.get(token) {
                let up_book = token_books.get("UP");
                let down_book = token_books.get("DOWN");
                let use_bid_price = config.limit_price_mode == "bid";

                let (up_price, down_price) = if use_bid_price {
                    (
                        up_book.and_then(|b| b.best_bid).unwrap_or(0.0),
                        down_book.and_then(|b| b.best_bid).unwrap_or(0.0),
                    )
                } else {
                    (
                        up_book.and_then(|b| b.best_ask).unwrap_or(0.0),
                        down_book.and_then(|b| b.best_ask).unwrap_or(0.0),
                    )
                };

                let up_has_asks = up_book.and_then(|b| b.best_ask).unwrap_or(0.0) > 0.0;
                let down_has_asks = down_book.and_then(|b| b.best_ask).unwrap_or(0.0) > 0.0;
                let min_t = config.buy_threshold;
                let max_t = config.max_buy_price;

                let current_chainlink = *current_prices.get(token).unwrap_or(&0.0);
                let ptb = *price_to_beat.get(token).unwrap_or(&0.0);
                let price_gap = if ptb > 0.0 {
                    (current_chainlink - ptb).abs() / ptb
                } else {
                    0.0
                };

                // 判断候选方向
                let candidate: Option<(&str, f64)> = if up_price > min_t
                    && up_price <= max_t
                    && up_price > down_price
                    && up_has_asks
                {
                    if gap_enabled
                        && (price_gap < current_gap_threshold || current_chainlink <= ptb)
                    {
                        buy_confirmations.remove(&token.to_string());
                        continue;
                    }
                    Some(("UP", up_price))
                } else if down_price > min_t
                    && down_price <= max_t
                    && down_price > up_price
                    && down_has_asks
                {
                    if gap_enabled
                        && (price_gap < current_gap_threshold || current_chainlink >= ptb)
                    {
                        buy_confirmations.remove(&token.to_string());
                        continue;
                    }
                    Some(("DOWN", down_price))
                } else {
                    None
                };

                match candidate {
                    Some((side, price)) => {
                        let count = buy_confirmations.entry(token.to_string()).or_insert(0);
                        *count += 1;
                        if *count >= config.buy_confirm_count.max(1) {
                            opportunities.push((token.to_owned(), side.to_owned(), price));
                        }
                    }
                    None => {
                        buy_confirmations.remove(&token.to_string());
                    }
                }
            }
        }

        // ===== 时段过滤：跳过亏损时段 =====
        if !config.disabled_hours_utc.is_empty() {
            let current_hour = chrono::Utc::now().hour();
            if config.disabled_hours_utc.contains(&current_hour) {
                opportunities.clear();
            }
        }

        if opportunities.is_empty() {
            continue;
        }

        // ===== 仓位分配：等额分配 + 硬顶限制 =====
        let window_cap = if config.max_window_capital > 0.0 {
            remaining_capital.min(config.max_window_capital)
        } else {
            remaining_capital
        };
        let n = opportunities.len().max(1) as f64;
        let trade_amounts: Vec<f64> = {
            let per_trade = window_cap / n;
            let capped = if config.max_position_size > 0.0 {
                per_trade.min(config.max_position_size)
            } else {
                per_trade
            };
            vec![capped; opportunities.len()]
        };

        let markets = state.markets_5m.read().await.clone();
        let window_end_time = chrono::DateTime::from_timestamp(window_end, 0)
            .map(|dt| dt.format("%H:%M UTC").to_string())
            .unwrap_or_default();

        // 模拟交易模式
        if config.paper_trading {
            for (i, (token, side, price)) in opportunities.iter().enumerate() {
                let trade_amount = trade_amounts[i].min(remaining_capital);
                let shares = (trade_amount / price * 100.0).floor() / 100.0;

                already_invested.push(token.clone());
                *used_capital += trade_amount;

                let slug_prefix = match token.as_str() {
                    "BTC" => "btc-updown-5m",
                    "ETH" => "eth-updown-5m",
                    "SOL" => "sol-updown-5m",
                    "XRP" => "xrp-updown-5m",
                    _ => "unknown",
                };
                let event_slug = format!("{}-{}", slug_prefix, current_window);
                let asset_id = markets
                    .get(token.as_str())
                    .map(|m| {
                        if side == "UP" {
                            m.up_token_id.clone()
                        } else {
                            m.down_token_id.clone()
                        }
                    })
                    .unwrap_or_default();

                let trade = TrendTradeRecord {
                    id: uuid::Uuid::new_v4().to_string(),
                    token: token.clone(),
                    side: side.clone(),
                    strategy_mode: "trend".to_string(),
                    signal_side: None,
                    window_timestamp: current_window,
                    buy_price: *price,
                    sell_price: None,
                    shares,
                    cost: trade_amount,
                    profit: None,
                    profit_pct: None,
                    status: TrendTradeStatus::Holding,
                    is_paper: true,
                    created_at: chrono::Utc::now().timestamp(),
                    settled_at: None,
                    window_end_time: window_end_time.clone(),
                    event_slug,
                    asset: asset_id,
                    buy_pending: false,
                    pending_sell_order_id: None,
                    pending_sell_created_at: None,
                    tx_hashes: Vec::new(),
                    events: Vec::new(),
                    realized_pnl: 0.0,
                    original_shares: shares,
                    pending_shares: 0.0,
                };

                let _ = state.log_tx.send(LogEvent::trade(
                    "🎭",
                    format!("[5m] 模拟买入 {} {} @ {:.0}¢", token, side, price * 100.0),
                    Some(format!("数量: {:.2}, 成本: ${:.2}", shares, trade_amount)),
                ));

                {
                    let mut trades = state.trend_trades_5m.write().await;
                    trades.push(trade.clone());
                    let _ = save_5m_trades(&trades);
                }
                let _ = state.trend_trade_5m_tx.send(trade);
            }
        } else {
            // ===== 真实交易模式（批量下单优化） =====
            let order_type_cfg = config.order_type.clone();

            // Step 1: 同步 pUSD 余额（仅一次）
            if let Err(e) = crate::arb_strategy::clob_client::sync_usdc_balance().await {
                let _ = state.log_tx.send(LogEvent::error(
                    "[5m] pUSD 余额同步失败".to_string(),
                    Some(e),
                ));
                return;
            }

            // Step 2: 并行构建 + 签名所有订单
            let build_futures: Vec<_> = opportunities
                .iter()
                .enumerate()
                .map(|(i, (token, side, price))| {
                    let market = markets.get(token.as_str()).cloned();
                    let side = side.clone();
                    let trade_amount = trade_amounts[i].min(remaining_capital);
                    let price = *price;
                    let token = token.clone();
                    let order_type_cfg = order_type_cfg.clone();

                    async move {
                        let m = match market {
                            Some(m) => m,
                            None => return Err((token, "市场数据不可用".to_string())),
                        };
                        let token_id = if side == "UP" {
                            &m.up_token_id
                        } else {
                            &m.down_token_id
                        };
                        let truncated_amount = (trade_amount * 100.0).floor() / 100.0;
                        let trade_decimal = rust_decimal::Decimal::from_str_exact(&format!(
                            "{:.2}",
                            truncated_amount
                        ))
                        .map_err(|e| (token.clone(), format!("金额错误: {}", e)))?;
                        let trade_budget =
                            rust_decimal::Decimal::from_str_exact(&format!("{:.6}", trade_amount))
                                .map_err(|e| (token.clone(), format!("金额错误: {}", e)))?;

                        use crate::arb_strategy::types::OrderType as StratOrderType;
                        let signed_result = match order_type_cfg {
                            StratOrderType::Market => {
                                let wp = {
                                    let wp = (price * 100.0).ceil() / 100.0;
                                    Some(
                                        rust_decimal::Decimal::from_str_exact(&format!(
                                            "{:.2}",
                                            wp
                                        ))
                                        .unwrap_or(
                                            rust_decimal::Decimal::from_str_exact("0.99").unwrap(),
                                        ),
                                    )
                                };
                                crate::arb_strategy::clob_client::build_and_sign_market_buy(
                                    token_id,
                                    trade_decimal,
                                    wp,
                                    trade_budget,
                                )
                                .await
                            }
                            StratOrderType::Limit => {
                                let shares = (trade_amount / price * 100.0).floor() / 100.0;
                                let truncated_price = (price * 10000.0).floor() / 10000.0;
                                let price_dec = rust_decimal::Decimal::from_str_exact(&format!(
                                    "{:.4}",
                                    truncated_price
                                ))
                                .map_err(|e| (token.clone(), format!("价格错误: {}", e)))?;
                                let shares_dec = rust_decimal::Decimal::from_str_exact(&format!(
                                    "{:.2}",
                                    shares
                                ))
                                .map_err(|e| (token.clone(), format!("数量错误: {}", e)))?;
                                crate::arb_strategy::clob_client::build_and_sign_limit_buy(
                                    token_id, price_dec, shares_dec,
                                )
                                .await
                            }
                        };

                        match signed_result {
                            Ok((signed, _)) => Ok((token, side, price, trade_amount, m, signed)),
                            Err(e) => Err((token, e)),
                        }
                    }
                })
                .collect();

            let build_results = join_all(build_futures).await;

            let mut signed_orders = Vec::new();
            let mut order_meta: Vec<(
                String,
                String,
                f64,
                f64,
                crate::arb_strategy::types::MarketData,
            )> = Vec::new();

            for result in build_results {
                match result {
                    Ok((token, side, price, trade_amount, market, signed)) => {
                        signed_orders.push(signed);
                        order_meta.push((token, side, price, trade_amount, market));
                    }
                    Err((token, e)) => {
                        let _ = state.log_tx.send(LogEvent::error(
                            format!("[5m] 构建订单失败: {}", token),
                            Some(e),
                        ));
                    }
                }
            }

            // Step 3: 一次性批量提交
            let batch_responses = if signed_orders.is_empty() {
                Vec::new()
            } else {
                let _ = state.log_tx.send(LogEvent::info(
                    format!("[5m] 📦 批量提交 {} 个订单", signed_orders.len()),
                    None,
                ));
                match crate::arb_strategy::clob_client::post_signed_orders(signed_orders).await {
                    Ok(r) => r,
                    Err(e) => {
                        let _ = state
                            .log_tx
                            .send(LogEvent::error("[5m] 批量提交失败".to_string(), Some(e)));
                        Vec::new()
                    }
                }
            };

            for (i, resp) in batch_responses.into_iter().enumerate() {
                if i >= order_meta.len() {
                    break;
                }
                let (ref token, ref side, price, trade_amount, ref market) = order_meta[i];

                if !resp.success {
                    let _ = state.log_tx.send(LogEvent::error(
                        format!("[5m] 订单被拒: {}", token),
                        resp.error_msg.clone(),
                    ));
                    continue;
                }

                let trade_result = {
                    let tx_hashes: Vec<String> = resp
                        .transaction_hashes
                        .iter()
                        .map(|h| format!("{h}"))
                        .collect();
                    let is_on_chain = !tx_hashes.is_empty();
                    let filled_shares: f64 = resp.taking_amount.to_string().parse().unwrap_or(0.0);
                    let filled_amount: f64 = resp.making_amount.to_string().parse().unwrap_or(0.0);
                    crate::arb_strategy::types::TradeResult {
                        order_id: resp.order_id,
                        status: resp.status,
                        filled_shares,
                        filled_amount,
                        is_on_chain,
                        transaction_hashes: tx_hashes,
                    }
                };

                // --- 以下与原逻辑一致 ---
                {
                    use polymarket_client_sdk_v2::clob::types::OrderStatusType;
                    let is_live = matches!(trade_result.status, OrderStatusType::Live);

                    let mut actual_shares = trade_result.filled_shares;
                    let mut actual_cost = if trade_result.filled_amount > 0.01 {
                        trade_result.filled_amount
                    } else {
                        actual_shares * price
                    };

                    // Live 状态：预期成交量作为占位
                    if is_live && actual_shares < 0.01 {
                        actual_shares = (trade_amount / price * 100.0).floor() / 100.0;
                        actual_cost = trade_amount;
                    }

                    // 成交量太少，跳过记录
                    if actual_shares < 1.0 {
                        let _ = state.log_tx.send(LogEvent::warning(
                            format!("[5m] {} {} 成交量太少，跳过", token, side),
                            None,
                        ));
                        continue;
                    }

                    already_invested.push(token.clone());
                    *used_capital += actual_cost;
                    crate::arb_strategy::clob_client::deduct_usdc_cache(actual_cost).await;

                    let slug_prefix = match token.as_str() {
                        "BTC" => "btc-updown-5m",
                        "ETH" => "eth-updown-5m",
                        "SOL" => "sol-updown-5m",
                        "XRP" => "xrp-updown-5m",
                        _ => "unknown",
                    };
                    let event_slug = format!("{}-{}", slug_prefix, current_window);
                    let asset_id = if side == "UP" {
                        market.up_token_id.clone()
                    } else {
                        market.down_token_id.clone()
                    };

                    let expected_shares = (trade_amount / price * 100.0).floor() / 100.0;
                    let pending_shares = if actual_shares < expected_shares * 0.99 {
                        expected_shares - actual_shares
                    } else {
                        0.0
                    };
                    let should_track_pending = is_live || pending_shares > 0.5;

                    let trade = TrendTradeRecord {
                        id: trade_result.order_id.clone(),
                        token: token.clone(),
                        side: side.clone(),
                        strategy_mode: "trend".to_string(),
                        signal_side: None,
                        window_timestamp: current_window,
                        buy_price: price,
                        sell_price: None,
                        shares: actual_shares,
                        cost: actual_cost,
                        profit: None,
                        profit_pct: None,
                        status: TrendTradeStatus::Holding,
                        is_paper: false,
                        created_at: chrono::Utc::now().timestamp(),
                        settled_at: None,
                        window_end_time: window_end_time.clone(),
                        event_slug,
                        asset: asset_id.clone(),
                        buy_pending: should_track_pending,
                        pending_sell_order_id: None,
                        pending_sell_created_at: None,
                        tx_hashes: trade_result.transaction_hashes.clone(),
                        events: Vec::new(),
                        realized_pnl: 0.0,
                        original_shares: expected_shares,
                        pending_shares,
                    };

                    let _ = state.log_tx.send(LogEvent::trade(
                        "💰",
                        format!("[5m] 真实买入 {} {} @ {:.0}¢", token, side, price * 100.0),
                        Some(format!(
                            "数量: {:.2}, 成本: ${:.2}",
                            actual_shares, actual_cost
                        )),
                    ));

                    {
                        let mut trades = state.trend_trades_5m.write().await;
                        trades.push(trade.clone());
                        let _ = save_5m_trades(&trades);
                    }

                    let _ = state.trend_trade_5m_tx.send(trade);

                    // 扣减余额缓存：同时更新 5m 本地缓存和 15m 共享缓存（共用同一 USDC 池）
                    deduct_balance_cache_5m(actual_cost).await;
                    deduct_balance_cache(actual_cost).await;

                    // 异步同步 CLOB 余额
                    let tid = asset_id;
                    tokio::spawn(async move {
                        crate::arb_strategy::clob_client::invalidate_usdc_cache().await;
                        tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
                        let _ =
                            crate::arb_strategy::clob_client::sync_conditional_balance(&tid).await;
                    });
                }
            }
        }

        invested_tokens.retain(|&w, _| w > current_window - 1800);
        invested_amount.retain(|&w, _| w > current_window - 1800);
        reverse_invested_tokens.retain(|&w, _| w > current_window - 1800);
        reverse_invested_amount.retain(|&w, _| w > current_window - 1800);
    }
}
