//! 策略逻辑模块
//!
//! 🚀 性能优化：
//! - 并行下单：四个币种同时下单，减少延迟
//! - 异步 Redeem：Redeem/结算检查不阻塞主循环
//! - 异步余额查询：pUSD 余额缓存+后台更新，不阻塞主循环
//! - 并发安全：使用 AtomicBool 防止重复操作
//! - 优化 Console：固定表格 + 滚动日志，清晰直观

use futures::future::join_all;
use serde::Deserialize;
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::Duration;
use tokio::sync::RwLock;

use crate::arb_strategy::config::{
    TrendStrategyConfig, recalculate_all_stats, save_stats, save_trades,
};
use crate::arb_strategy::console::{
    self, ConsoleEvent, FillLogData, RedeemLogData, SettleLogData, StatusType, StopLossLogData,
    TokenStatusRow, TradeLogData, WsLogData,
};
use crate::arb_strategy::market::query_usdc_balance;
use crate::arb_strategy::state::AppState;
use crate::arb_strategy::trade::{execute_real_sell, execute_real_trade, query_token_balance};
use crate::arb_strategy::types::{
    GapStatusUpdate, LogEvent, MarketData, TrendTradeRecord, TrendTradeStatus,
};
use crate::arb_strategy::utils::get_current_15min_window_timestamp;
use crate::arb_strategy::wallet::auto_check_and_redeem;
use chrono::Timelike;

/// 全局锁：防止 Redeem 检查并发执行
static REDEEM_RUNNING: AtomicBool = AtomicBool::new(false);
/// 全局锁：防止结算检查并发执行
static SETTLE_RUNNING: AtomicBool = AtomicBool::new(false);
/// 全局锁：防止余额查询并发执行
static BALANCE_UPDATING: AtomicBool = AtomicBool::new(false);

/// 缓存的 pUSD 余额
static CACHED_USDC_BALANCE: LazyLock<RwLock<f64>> = LazyLock::new(|| RwLock::new(0.0));
/// 余额缓存更新时间戳（毫秒）
static BALANCE_CACHE_TIME: AtomicI64 = AtomicI64::new(0);
/// 余额扣减抑制截止时间戳（毫秒）
/// 在此时间之前，后台刷新不会覆盖缓存（防止用旧的链上数据覆盖已扣减的值）
static BALANCE_SUPPRESS_UNTIL: AtomicI64 = AtomicI64::new(0);

/// 更新单个币种状态（发送到 console 渲染器）
fn update_token_status(
    token: &str,
    side: &str,
    price: f64,
    gap: f64,
    threshold: f64,
    chainlink: f64,
    _ptb: f64,
    status: &str,
    emoji: &str,
) {
    let status_type = match emoji {
        "✅" => StatusType::Holding,
        "🎯" => StatusType::Qualified,
        "⏸️" => StatusType::Waiting,
        "🏆" => StatusType::Won,
        "❌" => StatusType::Lost,
        "⏳" => StatusType::Watching,
        "⚠️" => StatusType::Warning,
        "⚪" => StatusType::Waiting,
        _ => StatusType::None,
    };

    console::update_token(TokenStatusRow {
        token: token.to_string(),
        side: side.to_string(),
        price,
        gap,
        threshold,
        chainlink,
        ptb: _ptb,
        status: status.to_string(),
        status_type,
        pnl: None,
    });
}

/// 更新币种状态（带盈亏信息）
#[allow(dead_code)]
fn update_token_status_with_pnl(
    token: &str,
    side: &str,
    price: f64,
    gap: f64,
    threshold: f64,
    chainlink: f64,
    ptb: f64,
    status: &str,
    status_type: StatusType,
    pnl: Option<f64>,
) {
    console::update_token(TokenStatusRow {
        token: token.to_string(),
        side: side.to_string(),
        price,
        gap,
        threshold,
        chainlink,
        ptb,
        status: status.to_string(),
        status_type,
        pnl,
    });
}

/// 重置表格（窗口切换时调用）
fn reset_status_table() {
    console::console_log(ConsoleEvent::ResetTable);
}

/// 获取缓存的 pUSD 余额（非阻塞）
///
/// 策略：
/// - 触发窗口内（最后 5 分钟）：缓存有效期 3 秒，确保准确
/// - 非触发时间：缓存有效期 30 秒，减少查询
/// - 缓存过期时触发后台异步更新
async fn get_cached_usdc_balance(
    wallet_addr: &str,
    default_capital: f64,
    in_trigger_window: bool,
) -> f64 {
    let now = chrono::Utc::now().timestamp_millis();
    let cache_time = BALANCE_CACHE_TIME.load(Ordering::SeqCst);
    let cache_age_ms = now - cache_time;

    // 触发窗口内用短缓存（3秒），非触发时间用长缓存（30秒）
    let cache_ttl_ms = if in_trigger_window { 3_000 } else { 30_000 };

    // 缓存有效
    if cache_age_ms < cache_ttl_ms {
        let balance = *CACHED_USDC_BALANCE.read().await;
        if balance > 0.0 {
            return balance;
        }
    }

    // 缓存过期或无效，触发后台更新（非阻塞）
    // 🔧 使用 compare_exchange 防止 TOCTOU 竞态
    if BALANCE_UPDATING
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .is_ok()
    {
        let addr = wallet_addr.to_string();

        tokio::spawn(async move {
            match query_usdc_balance(&addr).await {
                Ok(balance) => {
                    // 检查是否在抑制窗口内（刚扣减过余额，链上数据可能还未更新）
                    let suppress_until = BALANCE_SUPPRESS_UNTIL.load(Ordering::SeqCst);
                    let now_ms = chrono::Utc::now().timestamp_millis();
                    if now_ms < suppress_until {
                        // 在抑制窗口内：仅当链上余额比缓存更低时才更新（说明已上链）
                        let cached = *CACHED_USDC_BALANCE.read().await;
                        if balance < cached {
                            *CACHED_USDC_BALANCE.write().await = balance;
                            BALANCE_CACHE_TIME.store(now_ms, Ordering::SeqCst);
                        }
                    } else {
                        *CACHED_USDC_BALANCE.write().await = balance;
                        BALANCE_CACHE_TIME.store(now_ms, Ordering::SeqCst);
                    }
                }
                Err(e) => {
                    console::log_warning(format!("异步查询 pUSD 余额失败: {}", e));
                }
            }
            BALANCE_UPDATING.store(false, Ordering::SeqCst);
        });
    }

    // 真实交易模式下，无法确认链上余额时不使用配置资金兜底，避免余额未知仍尝试下单。
    let cached = *CACHED_USDC_BALANCE.read().await;
    if cached > 0.0 {
        cached
    } else {
        if default_capital > 0.0 {
            console::log_warning("未确认 pUSD 余额，真实交易本轮不下单".to_string());
        }
        0.0
    }
}

/// 下单后扣减缓存余额（立即生效，比等后台更新更准确）
///
/// 同时设置 10 秒抑制窗口，防止后台刷新用过期的链上数据覆盖已扣减的值
pub async fn deduct_balance_cache(amount: f64) {
    let mut balance = CACHED_USDC_BALANCE.write().await;
    *balance = (*balance - amount).max(0.0);
    let suppress_ms = chrono::Utc::now().timestamp_millis() + 10_000;
    BALANCE_SUPPRESS_UNTIL.store(suppress_ms, Ordering::SeqCst);
}

/// 强制刷新 USDC 余额缓存（重新从链上查询）
#[allow(dead_code)]
pub async fn invalidate_balance_cache() {
    BALANCE_CACHE_TIME.store(0, Ordering::SeqCst);
}

/// 计算动态价格差距阈值
///
/// 使用指数衰减：当剩余时间减少时，阈值从 far 值指数衰减到 near 值。
/// 这样在接近窗口结束时，阈值下降更快，更灵敏。
///
/// 公式: threshold = near + (far - near) * e^(-k * (far_secs - seconds_left) / (far_secs - near_secs))
/// 其中 k = 3.0（衰减系数，越大衰减越快）
///
/// 参数：
/// - config: 策略配置
/// - seconds_left: 距离窗口结束的剩余秒数
///
/// 返回：当前应该使用的价格差距阈值
pub fn calculate_dynamic_price_gap(config: &TrendStrategyConfig, seconds_left: u64) -> f64 {
    // 如果未启用动态价格差距，使用静态值
    if !config.price_gap_dynamic {
        return config.price_gap_threshold;
    }

    let far_secs = config.price_gap_far_secs as u64;
    let near_secs = config.price_gap_near_secs as u64;
    let far_val = config.price_gap_far;
    let near_val = config.price_gap_near;

    // 配置校验：防止除零和反向
    if far_secs <= near_secs {
        // 配置错误，回退到近端值
        return near_val;
    }
    if far_val < near_val {
        // 远端应该 >= 近端，配置错误时使用近端
        return near_val;
    }

    // 如果剩余时间 >= 远端时间，使用远端值
    if seconds_left >= far_secs {
        return far_val;
    }

    // 如果剩余时间 <= 近端时间，使用近端值
    if seconds_left <= near_secs {
        return near_val;
    }

    // 指数衰减：在 [near_secs, far_secs] 范围内
    // x = 从 far_secs 向 near_secs 的归一化距离 [0, 1]
    // x = 0 时在 far_secs（使用 far_val），x = 1 时在 near_secs（使用 near_val）
    let x = (far_secs - seconds_left) as f64 / (far_secs - near_secs) as f64;

    // 指数衰减系数 k=3.0，让接近结束时下降更快
    // e^(-k*x) 在 x=0 时为 1，在 x=1 时约为 0.05
    let decay_factor = (-3.0 * x).exp();

    // threshold = near + (far - near) * decay_factor
    near_val + (far_val - near_val) * decay_factor
}

pub fn is_reverse_strategy_mode(mode: &str) -> bool {
    mode.eq_ignore_ascii_case("reverse")
}

pub fn select_reverse_candidate(
    up_price: f64,
    down_price: f64,
    up_has_asks: bool,
    down_has_asks: bool,
    current_chainlink: f64,
    ptb: f64,
    min_price: f64,
    max_price: f64,
    gap_max: f64,
) -> Option<(&'static str, &'static str, f64)> {
    if ptb <= 0.0 || current_chainlink <= 0.0 {
        return None;
    }

    let price_gap = (current_chainlink - ptb).abs() / ptb;
    if gap_max > 0.0 && price_gap > gap_max {
        return None;
    }

    if current_chainlink > ptb
        && up_price > down_price
        && down_has_asks
        && down_price >= min_price
        && down_price <= max_price
    {
        Some(("UP", "DOWN", down_price))
    } else if current_chainlink < ptb
        && down_price > up_price
        && up_has_asks
        && up_price >= min_price
        && up_price <= max_price
    {
        Some(("DOWN", "UP", up_price))
    } else {
        None
    }
}

/// Gamma 事件响应
#[derive(Debug, Deserialize)]
pub struct GammaEvent {
    pub markets: Option<Vec<GammaMarket>>,
}

/// Gamma 市场
#[derive(Debug, Deserialize)]
pub struct GammaMarket {
    #[serde(rename = "outcomePrices")]
    pub outcome_prices: Option<String>,
    #[serde(rename = "clobTokenIds")]
    #[allow(dead_code)]
    pub clob_token_ids: Option<String>,
}

/// 查询官方结算结果
pub async fn fetch_official_outcome(token: &str, window_ts: i64) -> Option<String> {
    let prefix = match token {
        "BTC" => "btc-updown-15m",
        "ETH" => "eth-updown-15m",
        "SOL" => "sol-updown-15m",
        "XRP" => "xrp-updown-15m",
        _ => return None,
    };

    let slug = format!("{}-{}", prefix, window_ts);
    let url = format!("https://gamma-api.polymarket.com/events/slug/{}", slug);

    // 设置超时避免请求卡住
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());

    match client.get(&url).send().await {
        Ok(resp) if resp.status().is_success() => {
            if let Ok(event) = resp.json::<GammaEvent>().await {
                if let Some(markets) = event.markets {
                    if let Some(market) = markets.first() {
                        // outcome_prices: ["1", "0"] 表示 UP 赢, ["0", "1"] 表示 DOWN 赢
                        if let Some(prices) = &market.outcome_prices {
                            // 解析 JSON 字符串 "[\"1\", \"0\"]"
                            if let Ok(prices_arr) = serde_json::from_str::<Vec<String>>(prices) {
                                if prices_arr.len() >= 2 {
                                    let up_price: f64 = prices_arr[0].parse().unwrap_or(0.5);
                                    let down_price: f64 = prices_arr[1].parse().unwrap_or(0.5);

                                    // 收紧阈值避免在结算前误判结果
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
        Ok(resp) => {
            // 非成功状态码，静默处理
            let _ = resp;
        }
        Err(_) => {
            // 请求错误（超时等），静默处理
        }
    }
    None
}

/// 检查并结算交易
pub async fn check_and_settle_trades(state: &Arc<AppState>, current_window: i64) {
    let trend_config = state.trend_config.read().await.clone();
    let reverse_config = state.reverse_config.read().await.clone();
    let orderbook = state.latest_orderbook.read().await.clone();

    let mut trades = state.trend_trades.write().await;
    let mut stats = state.strategy_stats.write().await;

    // 🔧 自动修复：检测被止损 bug 错误标记的交易并恢复
    // 特征：Lost + profit_pct=-100% + sell_price=0 + events为空 + 有链上tx（买入成功但被误判）
    for trade in trades.iter_mut() {
        if trade.status == TrendTradeStatus::Lost
            && trade.profit_pct == Some(-100.0)
            && trade.sell_price == Some(0.0)
            && trade.events.is_empty()
            && !trade.tx_hashes.is_empty()
            && !trade.is_paper
        {
            console::log_warning(format!(
                "🔧 自动修复: {} {} 窗口 {} 被止损 bug 误标为 lost，恢复为 holding",
                trade.token, trade.side, trade.window_timestamp
            ));
            trade.status = TrendTradeStatus::Holding;
            trade.sell_price = None;
            trade.profit = None;
            trade.profit_pct = None;
            trade.settled_at = None;
        }
    }

    for trade in trades.iter_mut() {
        // 只处理 Holding 状态的交易
        if trade.status != TrendTradeStatus::Holding {
            continue;
        }

        // 检查是否是本窗口或之前窗口的交易
        if trade.window_timestamp > current_window {
            continue;
        }

        let config = if is_reverse_strategy_mode(&trade.strategy_mode) {
            &reverse_config
        } else {
            &trend_config
        };
        let auto_redeem_mode = config.sell_threshold >= 1.0;

        // 🔧 修复2: 检查 buy_pending 订单是否已成交（优先从 WS 缓存读取）
        if trade.buy_pending && !trade.is_paper {
            match crate::arb_strategy::trade::query_order_status_cached(state, &trade.id).await {
                Ok((status, matched_size, original_size, _order_price)) => {
                    use polymarket_client_sdk_v2::clob::types::OrderStatusType;
                    match status {
                        OrderStatusType::Matched => {
                            // 买单完全成交
                            let prev_shares = trade.shares;
                            trade.buy_pending = false;
                            trade.pending_shares = 0.0;

                            // 如果成交量增加了（之前部分成交，现在完全成交）
                            if matched_size > prev_shares + 0.01 {
                                let new_filled = matched_size - prev_shares;
                                console::console_log(ConsoleEvent::Fill(FillLogData {
                                    token: trade.token.clone(),
                                    side: trade.side.clone(),
                                    filled: matched_size,
                                    total: trade.original_shares.max(matched_size),
                                    price: trade.buy_price,
                                    order_id: trade.id.clone(),
                                }));
                                console::log_info(format!(
                                    "挂单成交: {} {} 新增 {:.2} 股，总计 {:.2} 股",
                                    trade.token, trade.side, new_filled, matched_size
                                ));
                            }

                            trade.shares = matched_size;
                            trade.cost = matched_size * trade.buy_price;
                        }
                        OrderStatusType::Canceled => {
                            // 买单已取消
                            trade.buy_pending = false;
                            trade.pending_shares = 0.0;

                            if trade.shares < 1.0 {
                                // 没有成交量，标记为失败
                                trade.status = TrendTradeStatus::Lost;
                                trade.profit = Some(0.0);
                                trade.profit_pct = Some(0.0);
                                trade.settled_at = Some(chrono::Utc::now().timestamp());
                                console::log_warning(format!(
                                    "买单已取消: {} {}",
                                    trade.token, trade.side
                                ));
                                continue;
                            } else {
                                // 有部分成交，保持 Holding 状态
                                console::log_info(format!(
                                    "买单取消，保留已成交部分: {} {} {:.2} 股",
                                    trade.token, trade.side, trade.shares
                                ));
                            }
                        }
                        OrderStatusType::Live => {
                            // 仍在挂单中
                            let now = chrono::Utc::now().timestamp();
                            let elapsed = now - trade.created_at;

                            // 更新部分成交信息
                            if matched_size > trade.shares + 0.01 {
                                let new_filled = matched_size - trade.shares;
                                trade.shares = matched_size;
                                trade.cost = matched_size * trade.buy_price;
                                trade.pending_shares = original_size - matched_size;

                                console::log_info(format!(
                                    "部分成交更新: {} {} 新增 {:.2} 股，剩余挂单 {:.2} 股",
                                    trade.token, trade.side, new_filled, trade.pending_shares
                                ));
                            }

                            // 检查是否超时（5分钟）
                            if elapsed > 300 {
                                // 超时，取消订单
                                if let Err(e) =
                                    crate::arb_strategy::trade::cancel_order(&trade.id).await
                                {
                                    console::log_warning(format!(
                                        "取消超时买单失败: {} - {}",
                                        trade.id, e
                                    ));
                                } else {
                                    trade.buy_pending = false;
                                    trade.pending_shares = 0.0;

                                    if trade.shares < 1.0 {
                                        trade.status = TrendTradeStatus::Lost;
                                        trade.profit = Some(0.0);
                                        trade.profit_pct = Some(0.0);
                                        trade.settled_at = Some(chrono::Utc::now().timestamp());
                                    }
                                    console::log_warning(format!(
                                        "买单超时取消: {} {} (已成交 {:.2} 股)",
                                        trade.token, trade.side, trade.shares
                                    ));
                                }
                            }
                        }
                        _ => {}
                    }
                }
                Err(e) => {
                    console::log_warning(format!("查询买单状态失败: {} - {}", trade.id, e));
                }
            }
        }

        // 🔧 修复4: 检查 pending_sell 订单是否已成交（优先从 WS 缓存读取）
        if let Some(ref sell_order_id) = trade.pending_sell_order_id.clone() {
            if !trade.is_paper {
                match crate::arb_strategy::trade::query_order_status_cached(state, sell_order_id)
                    .await
                {
                    Ok((status, matched_size, _, order_price)) => {
                        use polymarket_client_sdk_v2::clob::types::OrderStatusType;
                        match status {
                            OrderStatusType::Matched => {
                                // 卖单已成交，使用实际挂单价格而非配置值
                                let sell_price = if order_price > 0.0 {
                                    order_price
                                } else {
                                    config.sell_threshold
                                };
                                let sell_value = matched_size * sell_price;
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

                                trade.shares = matched_size;
                                trade.sell_price = Some(sell_price);
                                trade.profit = Some(total_profit);
                                trade.profit_pct = Some(profit_pct);
                                trade.status = TrendTradeStatus::SoldAt99;
                                trade.settled_at = Some(chrono::Utc::now().timestamp());
                                trade.pending_sell_order_id = None;

                                console::console_log(ConsoleEvent::Settle(SettleLogData {
                                    token: trade.token.clone(),
                                    side: trade.side.clone(),
                                    won: true,
                                    pnl: total_profit,
                                    pnl_pct: profit_pct,
                                }));

                                stats.total_trades += 1;
                                stats.winning_trades += 1;
                                stats.total_invested += original_cost;
                                stats.total_profit += total_profit;
                                continue;
                            }
                            OrderStatusType::Canceled => {
                                // 卖单已取消，清除追踪
                                trade.pending_sell_order_id = None;
                                trade.pending_sell_created_at = None;
                                console::log_info(format!(
                                    "卖单已取消: {} {}",
                                    trade.token, trade.side
                                ));
                            }
                            OrderStatusType::Live => {
                                // 仍在挂单中，检查是否超时（2分钟）
                                if let Some(created_at) = trade.pending_sell_created_at {
                                    let now = chrono::Utc::now().timestamp();
                                    if now - created_at > 120 {
                                        // 超时，取消卖单后允许重新评估
                                        if let Err(e) =
                                            crate::arb_strategy::trade::cancel_order(sell_order_id)
                                                .await
                                        {
                                            console::log_warning(format!(
                                                "取消超时卖单失败: {}",
                                                e
                                            ));
                                            continue;
                                        } else {
                                            trade.pending_sell_order_id = None;
                                            trade.pending_sell_created_at = None;
                                            console::log_warning(format!(
                                                "卖单超时取消: {} {} (将重新评估)",
                                                trade.token, trade.side
                                            ));
                                        }
                                    } else {
                                        // 未超时，挂单仍在存活中，跳过避免重复提交
                                        continue;
                                    }
                                } else {
                                    continue;
                                }
                            }
                            _ => {
                                // 未知状态，有 pending 订单时跳过避免重复提交
                                continue;
                            }
                        }
                    }
                    Err(e) => {
                        console::log_warning(format!("查询卖单状态失败: {}", e));
                        // 查询失败时有 pending 订单，跳过避免重复提交
                        continue;
                    }
                }
            }
        }

        // 获取当前价格
        let current_price = orderbook
            .get(&trade.token)
            .and_then(|b| b.get(&trade.side))
            .and_then(|b| b.best_bid)
            .unwrap_or(0.0);

        // === 止损检查（仅限当前窗口的交易） ===
        // 🔧 修复：过期窗口的交易不走止损，由官方结算逻辑处理
        // 原因：窗口结束后 orderbook 切换到新窗口 token，价格会骤降到 ~50¢
        // 导致误判为"跌幅 50%"触发止损，且 state.markets 指向新 token 查余额为 0
        if trade.pending_sell_order_id.is_some() {
            // pending_sell 追踪逻辑未 continue 说明已被取消/超时，可继续到下面的卖出逻辑
        } else if config.stop_loss_pct > 0.0
            && current_price > 0.0
            && trade.window_timestamp == current_window
        {
            let price_drop = (trade.buy_price - current_price) / trade.buy_price;

            // 获取该交易的止损确认计数
            let mut confirmations = state.stop_loss_confirmations.write().await;
            let confirm_count = confirmations.entry(trade.id.clone()).or_insert(0);

            if price_drop >= config.stop_loss_pct {
                // 满足止损条件，增加确认计数
                *confirm_count += 1;

                // 检查是否达到确认次数
                if *confirm_count < config.stop_loss_confirm_count {
                    // 节流日志：只在第一次确认时打印
                    if *confirm_count == 1 {
                        console::log_warning(format!(
                            "{} {} 止损确认中: 跌幅 {:.1}%",
                            trade.token,
                            trade.side,
                            price_drop * 100.0
                        ));
                    }
                    drop(confirmations); // 释放锁
                    continue;
                }

                // 达到确认次数，执行止损
                console::log_warning(format!(
                    "{} {} 止损确认完成，执行止损卖出",
                    trade.token, trade.side
                ));

                // 重置计数（止损后清除）
                confirmations.remove(&trade.id);
                drop(confirmations); // 释放锁
                // 触发止损
                // 🔧 修复：使用 trade.asset（买入时记录的 token_id），而非 state.markets
                // 避免窗口切换后 state.markets 指向新 token 导致查错余额
                let token_id = if !trade.asset.is_empty() {
                    Some(trade.asset.clone())
                } else {
                    let markets = state.markets.read().await;
                    markets.get(&trade.token).map(|m| {
                        if trade.side == "UP" {
                            m.up_token_id.clone()
                        } else {
                            m.down_token_id.clone()
                        }
                    })
                };

                // 真实交易模式下执行止损卖出
                if !trade.is_paper {
                    if let Some(tid) = &token_id {
                        // 🔧 改进：先检查原买入订单状态（优先从 WS 缓存读取）
                        // 如果原订单还在 Live 状态（未成交），应该先取消而不是卖出
                        if let Ok((order_status, matched_size, _original_size, _order_price)) =
                            crate::arb_strategy::trade::query_order_status_cached(state, &trade.id)
                                .await
                        {
                            use polymarket_client_sdk_v2::clob::types::OrderStatusType;
                            match order_status {
                                OrderStatusType::Live => {
                                    // 原买单仍在挂单中，取消它而不是卖出
                                    console::log_warning(format!(
                                        "原买单仍挂单中 (matched={:.2})，取消",
                                        matched_size
                                    ));
                                    if let Err(e) =
                                        crate::arb_strategy::trade::cancel_order(&trade.id).await
                                    {
                                        console::log_error(format!("取消原订单失败: {}", e));
                                    }
                                    // 如果有部分成交，更新 shares 为实际成交量
                                    if matched_size > 0.0 {
                                        trade.shares = matched_size;
                                        trade.cost = matched_size * trade.buy_price;
                                    } else {
                                        // 完全未成交，标记为取消
                                        trade.status = TrendTradeStatus::Lost;
                                        trade.sell_price = Some(0.0);
                                        trade.profit = Some(0.0);
                                        trade.profit_pct = Some(0.0);
                                        trade.settled_at = Some(chrono::Utc::now().timestamp());
                                        console::log_info("原买单完全未成交，已取消");
                                        continue;
                                    }
                                }
                                OrderStatusType::Canceled | OrderStatusType::Unmatched => {
                                    // 原订单已取消或未匹配
                                    console::log_info("原买单已取消/未匹配，跳过止损");
                                    trade.status = TrendTradeStatus::Lost;
                                    trade.sell_price = Some(0.0);
                                    trade.profit = Some(0.0);
                                    trade.profit_pct = Some(0.0);
                                    trade.settled_at = Some(chrono::Utc::now().timestamp());
                                    continue;
                                }
                                _ => {
                                    // Matched 或其他状态，继续止损流程
                                }
                            }
                        }

                        // 用实际可卖数量来卖，并用它来计算本次止损的真实盈亏
                        let (bal, redeemable) = query_token_balance(tid)
                            .await
                            .unwrap_or((trade.shares, false));

                        // 如果可 redeem，说明赢了，不需要止损
                        if redeemable {
                            console::log_info(format!(
                                "{} {} 已可 redeem，跳过止损",
                                trade.token, trade.side
                            ));
                            continue;
                        }

                        let sell_shares = bal.min(trade.shares);
                        if sell_shares <= 0.0 {
                            console::log_warning(format!(
                                "{} {} 止损失败: 可卖数量为 0，标记为已结算",
                                trade.token, trade.side
                            ));
                            trade.status = TrendTradeStatus::Lost;
                            trade.sell_price = Some(0.0);
                            trade.profit = Some(-trade.cost);
                            trade.profit_pct = Some(-100.0);
                            trade.settled_at = Some(chrono::Utc::now().timestamp());
                            continue;
                        }
                        // 让交易记录 shares 对齐到"实际可卖/实际卖出"的数量，避免后续盈亏计算虚高
                        trade.shares = sell_shares;

                        // 🔧 根据配置选择市价单或限价单止损
                        if config.stop_loss_use_market {
                            // ========== 市价单止损（FAK 模式，最快速度卖出） ==========
                            use polymarket_client_sdk_v2::types::Decimal;
                            use std::str::FromStr;

                            // 同步 token 余额到 CLOB
                            if let Err(e) =
                                crate::arb_strategy::clob_client::sync_conditional_balance(tid)
                                    .await
                            {
                                console::log_warning(format!("同步 token 余额失败: {}", e));
                            }

                            let shares_decimal = Decimal::from_str(&format!("{:.2}", sell_shares))
                                .unwrap_or_default();

                            match crate::arb_strategy::clob_client::submit_market_sell(
                                tid,
                                shares_decimal,
                            )
                            .await
                            {
                                Ok(result) => {
                                    // 解析成交信息
                                    let filled_shares: f64 =
                                        result.making_amount.to_string().parse().unwrap_or(0.0);
                                    let filled_amount: f64 =
                                        result.taking_amount.to_string().parse().unwrap_or(0.0);
                                    let tx_hashes_str: Vec<String> = result
                                        .transaction_hashes
                                        .iter()
                                        .map(|h| format!("{h}"))
                                        .collect();
                                    let is_on_chain = !tx_hashes_str.is_empty();

                                    // 🔧 记录链上交易哈希
                                    if !tx_hashes_str.is_empty() {
                                        trade.tx_hashes.extend(tx_hashes_str.clone());
                                    }

                                    // 计算实际成交价（如果有成交）
                                    let actual_sell_price = if filled_shares > 0.0 {
                                        filled_amount / filled_shares
                                    } else {
                                        current_price
                                    };

                                    // 🔧 修复3: 检查是否有残余未成交
                                    let remaining_shares = sell_shares - filled_shares;
                                    if remaining_shares > 0.5 {
                                        // 有较多残余，发出告警并保持 Holding 状态等待二次止损
                                        console::log_warning(format!(
                                            "市价止损部分成交: {} {} 成交 {:.2}/{:.2}股，残余 {:.2}股",
                                            trade.token,
                                            trade.side,
                                            filled_shares,
                                            sell_shares,
                                            remaining_shares
                                        ));
                                        let _ = state.log_tx.send(LogEvent::warning(
                                            format!(
                                                "⚠️ 止损部分成交 {} {}",
                                                trade.token, trade.side
                                            ),
                                            Some(format!(
                                                "成交 {:.2} 股，残余 {:.2} 股",
                                                filled_shares, remaining_shares
                                            )),
                                        ));

                                        // 更新 cost 和 shares 为残余部分，下次循环继续止损
                                        if filled_shares > 0.0 {
                                            // 按比例扣除已成交部分的成本
                                            let sold_cost =
                                                trade.cost * (filled_shares / sell_shares);
                                            let sold_value = filled_shares * actual_sell_price;
                                            let partial_pnl = sold_value - sold_cost;

                                            // 🔧 记录部分止损事件
                                            trade.events.push(
                                                crate::arb_strategy::types::TradeEvent {
                                                    event_type: "stop_loss".to_string(),
                                                    shares: filled_shares,
                                                    price: actual_sell_price,
                                                    pnl: partial_pnl,
                                                    timestamp: chrono::Utc::now().timestamp(),
                                                    order_id: Some(result.order_id.clone()),
                                                    tx_hash: tx_hashes_str.first().cloned(),
                                                },
                                            );

                                            // 累计已实现盈亏
                                            trade.realized_pnl += partial_pnl;
                                            trade.cost -= sold_cost;
                                            trade.shares = remaining_shares;
                                        }
                                        // 不标记为 StopLoss，保持 Holding 状态等下次循环继续止损
                                        continue;
                                    }

                                    let actual_shares = if filled_shares > 0.0 {
                                        filled_shares
                                    } else {
                                        sell_shares
                                    };
                                    let sell_value = actual_shares * actual_sell_price;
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

                                    trade.shares = actual_shares;
                                    trade.sell_price = Some(actual_sell_price);
                                    trade.profit = Some(total_profit);
                                    trade.profit_pct = Some(profit_pct);
                                    trade.status = TrendTradeStatus::StopLoss;
                                    trade.settled_at = Some(chrono::Utc::now().timestamp());

                                    console::console_log(ConsoleEvent::StopLoss(StopLossLogData {
                                        token: trade.token.clone(),
                                        side: trade.side.clone(),
                                        shares: actual_shares,
                                        price: actual_sell_price,
                                        pnl: total_profit,
                                        pnl_pct: profit_pct,
                                        is_market: true,
                                    }));
                                    let _ = is_on_chain; // 保留变量

                                    // 推送止损日志到前端
                                    let _ = state.log_tx.send(LogEvent::warning(
                                        format!("🛑 市价止损 {} {}", trade.token, trade.side),
                                        Some(format!(
                                            "@ {:.1}¢, 亏损 ${:.2} ({:.1}%)",
                                            actual_sell_price * 100.0,
                                            total_profit.abs(),
                                            profit_pct.abs()
                                        )),
                                    ));

                                    stats.total_trades += 1;
                                    stats.losing_trades += 1;
                                    stats.total_invested += original_cost;
                                    stats.total_profit += total_profit;
                                }
                                Err(e) => {
                                    console::log_error(format!(
                                        "市价止损失败: {} {} - {}",
                                        trade.token, trade.side, e
                                    ));
                                    // 市价单失败（无买盘等），保持 Holding 状态等下次检查
                                    continue;
                                }
                            }
                        } else {
                            // ========== 限价单止损（原有逻辑） ==========
                            // 计算止损卖出价格（应用 buffer，更容易成交）
                            // stop_loss_price_buffer_bps = 50 表示 0.5%，卖出价 = best_bid * 0.995
                            let buffer_ratio =
                                1.0 - (config.stop_loss_price_buffer_bps as f64 / 10000.0);
                            let stop_loss_sell_price = (current_price * buffer_ratio).max(0.01); // 最低 1¢

                            // 使用带过期时间的卖单（2分钟过期，止损要快）
                            let order_id =
                                match crate::arb_strategy::trade::execute_real_sell_with_expiry(
                                    tid,
                                    sell_shares,
                                    stop_loss_sell_price,
                                    Some(2),
                                )
                                .await
                                {
                                    Ok(id) => {
                                        console::log_info(format!(
                                            "限价止损已提交: {} {} @ {:.1}¢, ID: {}...",
                                            trade.token,
                                            trade.side,
                                            stop_loss_sell_price * 100.0,
                                            &id[..8.min(id.len())]
                                        ));
                                        id
                                    }
                                    Err(e) => {
                                        console::log_error(format!(
                                            "限价止损失败: {} {} - {}",
                                            trade.token, trade.side, e
                                        ));
                                        continue;
                                    }
                                };

                            // 🚀 优化：直接从 WS 缓存查询订单状态（不再等待 3 秒）
                            // WS 会实时推送订单状态更新，缓存在 10 秒内有效
                            let (order_status, matched_size, _, _order_price) =
                                match crate::arb_strategy::trade::query_order_status_cached(
                                    state, &order_id,
                                )
                                .await
                                {
                                    Ok(result) => result,
                                    Err(e) => {
                                        console::log_warning(format!(
                                            "查询止损订单状态失败: {}",
                                            e
                                        ));
                                        continue; // 查询失败，保持 Holding 状态等下次检查
                                    }
                                };

                            use polymarket_client_sdk_v2::clob::types::OrderStatusType;
                            match order_status {
                                OrderStatusType::Matched => {
                                    // ✅ 止损卖单已成交
                                    let actual_sell_price = stop_loss_sell_price;
                                    let actual_shares = if matched_size > 0.0 {
                                        matched_size
                                    } else {
                                        sell_shares
                                    };
                                    let sell_value = actual_shares * actual_sell_price;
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

                                    trade.shares = actual_shares;
                                    trade.sell_price = Some(actual_sell_price);
                                    trade.profit = Some(total_profit);
                                    trade.profit_pct = Some(profit_pct);
                                    trade.status = TrendTradeStatus::StopLoss;
                                    trade.settled_at = Some(chrono::Utc::now().timestamp());

                                    console::console_log(ConsoleEvent::StopLoss(StopLossLogData {
                                        token: trade.token.clone(),
                                        side: trade.side.clone(),
                                        shares: actual_shares,
                                        price: actual_sell_price,
                                        pnl: total_profit,
                                        pnl_pct: profit_pct,
                                        is_market: false,
                                    }));

                                    // 推送止损日志到前端
                                    let _ = state.log_tx.send(LogEvent::warning(
                                        format!("🛑 限价止损成交 {} {}", trade.token, trade.side),
                                        Some(format!(
                                            "@ {:.1}¢, 亏损 ${:.2} ({:.1}%)",
                                            actual_sell_price * 100.0,
                                            total_profit.abs(),
                                            profit_pct.abs()
                                        )),
                                    ));

                                    stats.total_trades += 1;
                                    stats.losing_trades += 1;
                                    stats.total_invested += original_cost;
                                    stats.total_profit += total_profit;
                                }
                                OrderStatusType::Live => {
                                    // ⏳ 止损卖单还在挂单中，记录 pending 防止重复提交
                                    trade.pending_sell_order_id = Some(order_id.clone());
                                    trade.pending_sell_created_at =
                                        Some(chrono::Utc::now().timestamp());
                                    continue;
                                }
                                _ => {
                                    // ❌ 止损卖单取消/失败，不设 pending 允许下次重试
                                    console::log_warning(format!(
                                        "限价止损未成交 (status={:?})，等待下次",
                                        order_status
                                    ));
                                    continue;
                                }
                            }
                        }
                    } else {
                        console::log_warning("无法获取 token_id，跳过止损");
                        continue;
                    }
                } else {
                    // 模拟交易模式：直接记录止损
                    let buffer_ratio = 1.0 - (config.stop_loss_price_buffer_bps as f64 / 10000.0);
                    let actual_sell_price = (current_price * buffer_ratio).max(0.01);
                    let sell_value = trade.shares * actual_sell_price;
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

                    trade.sell_price = Some(actual_sell_price);
                    trade.profit = Some(total_profit);
                    trade.profit_pct = Some(profit_pct);
                    trade.status = TrendTradeStatus::StopLoss;
                    trade.settled_at = Some(chrono::Utc::now().timestamp());

                    console::console_log(ConsoleEvent::StopLoss(StopLossLogData {
                        token: trade.token.clone(),
                        side: trade.side.clone(),
                        shares: trade.shares,
                        price: actual_sell_price,
                        pnl: total_profit,
                        pnl_pct: profit_pct,
                        is_market: false,
                    }));

                    stats.total_trades += 1;
                    stats.losing_trades += 1;
                    stats.total_invested += original_cost;
                    stats.total_profit += total_profit;
                }

                continue; // 已处理止损，跳过后续检查
            } else {
                // 价格恢复，重置确认计数
                if *confirm_count > 0 {
                    console::log_info(format!(
                        "{} {} 价格恢复，重置止损计数",
                        trade.token, trade.side
                    ));
                    *confirm_count = 0;
                }
                drop(confirmations);
            }
        }

        // === 检查是否达到卖出阈值（在窗口内提前卖出）===
        // 仅在非 auto_redeem_mode 下才提前卖出；有 pending 卖单时跳过
        if !auto_redeem_mode
            && trade.pending_sell_order_id.is_none()
            && trade.window_timestamp == current_window
            && current_price >= config.sell_threshold
        {
            // 获取 token_id（用于真实卖出）
            let token_id = {
                let markets = state.markets.read().await;
                markets.get(&trade.token).map(|m| {
                    if trade.side == "UP" {
                        m.up_token_id.clone()
                    } else {
                        m.down_token_id.clone()
                    }
                })
            };

            // 真实交易模式下执行卖出
            if !trade.is_paper {
                if let Some(tid) = &token_id {
                    let (bal, _redeemable) = query_token_balance(tid)
                        .await
                        .unwrap_or((trade.shares, false));
                    let sell_shares = bal.min(trade.shares);
                    if sell_shares <= 0.0 {
                        console::log_warning(format!(
                            "{} {} 卖出失败: 可卖数量为 0",
                            trade.token, trade.side
                        ));
                        continue;
                    }
                    trade.shares = sell_shares;

                    let order_id = match execute_real_sell(tid, sell_shares, current_price).await {
                        Ok(id) => id,
                        Err(e) => {
                            console::log_error(format!(
                                "{} {} 卖出失败: {}",
                                trade.token, trade.side, e
                            ));
                            // 卖出失败，继续等待下次尝试
                            continue;
                        }
                    };

                    // 🔧 查询订单状态，确认是否成交（优先从 WS 缓存）
                    let (order_status, matched_size, _, _order_price) =
                        match crate::arb_strategy::trade::query_order_status_cached(
                            state, &order_id,
                        )
                        .await
                        {
                            Ok(r) => r,
                            Err(e) => {
                                console::log_warning(format!("查询卖单状态失败: {}", e));
                                continue;
                            }
                        };

                    use polymarket_client_sdk_v2::clob::types::OrderStatusType;
                    match order_status {
                        OrderStatusType::Matched => {
                            // 🔧 使用实际成交量来计算收益
                            let actual_shares = if matched_size > 0.0 {
                                matched_size
                            } else {
                                sell_shares
                            };
                            trade.shares = actual_shares;

                            console::console_log(ConsoleEvent::Fill(FillLogData {
                                token: trade.token.clone(),
                                side: trade.side.clone(),
                                filled: actual_shares,
                                total: sell_shares,
                                price: current_price,
                                order_id: order_id.clone(),
                            }));
                            // 继续到下面记录收益
                        }
                        OrderStatusType::Live => {
                            // 🔧 修复4: 挂单中，记录订单 ID 用于后续追踪
                            trade.pending_sell_order_id = Some(order_id.clone());
                            trade.pending_sell_created_at = Some(chrono::Utc::now().timestamp());
                            console::log_info(format!("{} {} 卖单挂单中", trade.token, trade.side));
                            continue;
                        }
                        _ => {
                            console::log_warning(format!("卖单未成交 (status={:?})", order_status));
                            continue;
                        }
                    }
                } else {
                    console::log_warning("无法获取 token_id，跳过卖出");
                    continue;
                }
            }
            // Paper trading 模拟卖出：直接按 current_price 记录
            // （真实交易已在上面处理完毕，到这里只剩 paper）

            // 卖出成功，记录收益（使用实际成交量 trade.shares）
            {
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

                console::console_log(ConsoleEvent::Settle(SettleLogData {
                    token: trade.token.clone(),
                    side: trade.side.clone(),
                    won: true,
                    pnl: total_profit,
                    pnl_pct: profit_pct,
                }));

                let icon = if trade.is_paper { "🎭" } else { "💵" };
                let _ = state.log_tx.send(LogEvent::success(
                    format!("{} 卖出成功 {} {}", icon, trade.token, trade.side),
                    Some(format!(
                        "@ {:.0}¢, 利润 ${:.2} ({:.1}%)",
                        current_price * 100.0,
                        total_profit,
                        profit_pct
                    )),
                ));

                stats.total_trades += 1;
                stats.winning_trades += 1;
                stats.total_invested += original_cost;
                stats.total_profit += total_profit;
            }
        }
        // === 窗口即将结束紧急出清（距结束 ≤30 秒，限价单转市价） ===
        else if !auto_redeem_mode
            && trade.pending_sell_order_id.is_some()
            && trade.window_timestamp == current_window
            && {
                let wend = current_window + 15 * 60;
                let sleft = wend - chrono::Utc::now().timestamp();
                sleft <= 30 && sleft > 0
            }
        {
            let seconds_left = (current_window + 15 * 60) - chrono::Utc::now().timestamp();
            if !trade.is_paper {
                let pending_id = trade.pending_sell_order_id.clone().unwrap();
                // 取消挂单
                if let Err(e) = crate::arb_strategy::trade::cancel_order(&pending_id).await {
                    console::log_warning(format!("紧急出清取消挂单失败: {}", e));
                } else {
                    trade.pending_sell_order_id = None;
                    trade.pending_sell_created_at = None;
                    console::log_warning(format!(
                        "⚡ 窗口即将结束({}s)，{} {} 限价卖单转市价出清",
                        seconds_left, trade.token, trade.side
                    ));

                    // 提交市价卖单（FAK 模式）
                    let token_id = {
                        let markets = state.markets.read().await;
                        markets.get(&trade.token).map(|m| {
                            if trade.side == "UP" {
                                m.up_token_id.clone()
                            } else {
                                m.down_token_id.clone()
                            }
                        })
                    };
                    if let Some(tid) = token_id {
                        // 使用真正的市价单（FAK 模式）而非 1¢ 限价单
                        use polymarket_client_sdk_v2::types::Decimal;
                        use std::str::FromStr;

                        if let Err(e) =
                            crate::arb_strategy::clob_client::sync_conditional_balance(&tid).await
                        {
                            console::log_warning(format!("同步 token 余额失败: {}", e));
                        }

                        let shares_decimal =
                            Decimal::from_str(&format!("{:.2}", trade.shares)).unwrap_or_default();

                        match crate::arb_strategy::clob_client::submit_market_sell(
                            &tid,
                            shares_decimal,
                        )
                        .await
                        {
                            Ok(result) => {
                                let filled_shares: f64 =
                                    result.making_amount.to_string().parse().unwrap_or(0.0);
                                let filled_amount: f64 =
                                    result.taking_amount.to_string().parse().unwrap_or(0.0);

                                if filled_shares > 0.01 {
                                    let sell_price = filled_amount / filled_shares;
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
                                        trade.events.push(crate::arb_strategy::types::TradeEvent {
                                            event_type: "emergency_partial_sell".to_string(),
                                            shares: filled_shares,
                                            price: sell_price,
                                            pnl: partial_pnl,
                                            timestamp: chrono::Utc::now().timestamp(),
                                            order_id: Some(result.order_id.clone()),
                                            tx_hash: None,
                                        });
                                        console::log_info(format!(
                                            "紧急卖出部分成交: {:.2}/{:.2} 股 @ {:.2}¢, 残余 {:.2} 股等待结算",
                                            filled_shares,
                                            filled_shares + remaining,
                                            sell_price * 100.0,
                                            remaining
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
                                        trade.sell_price = Some(sell_price);
                                        trade.profit = Some(total_profit);
                                        trade.profit_pct = Some(profit_pct);
                                        trade.settled_at = Some(chrono::Utc::now().timestamp());
                                        trade.status =
                                            crate::arb_strategy::types::TrendTradeStatus::SoldAt99;
                                        // 🔧 紧急出清也更新统计
                                        stats.total_trades += 1;
                                        if total_profit > 0.0 {
                                            stats.winning_trades += 1;
                                        } else {
                                            stats.losing_trades += 1;
                                        }
                                        stats.total_invested += original_cost;
                                        stats.total_profit += total_profit;
                                        console::log_info(format!(
                                            "紧急市价卖出成交: {:.2} 股 @ {:.2}¢, 收入 ${:.2}",
                                            filled_shares,
                                            sell_price * 100.0,
                                            filled_amount
                                        ));
                                    }
                                } else {
                                    trade.pending_sell_order_id = Some(result.order_id);
                                    trade.pending_sell_created_at =
                                        Some(chrono::Utc::now().timestamp());
                                    console::log_warning(
                                        "紧急市价卖出未完全成交，转为 pending".to_string(),
                                    );
                                }

                                let emergency_tx: Vec<String> = result
                                    .transaction_hashes
                                    .iter()
                                    .map(|h| format!("{h}"))
                                    .collect();
                                if !emergency_tx.is_empty() {
                                    trade.tx_hashes.extend(emergency_tx);
                                }
                            }
                            Err(e) => {
                                console::log_error(format!("紧急市价卖出失败: {}", e));
                            }
                        }
                    }
                }
            }
        }
        // 检查是否窗口结束（需要从官方 API 获取结算结果）
        else if trade.window_timestamp < current_window {
            // 🔧 真实交易：先验证链上是否真的有持仓
            if !trade.is_paper {
                // 获取 token_id（优先用 trade.asset，避免窗口切换后 state.markets 指向新 token）
                let token_id = if !trade.asset.is_empty() {
                    Some(trade.asset.clone())
                } else {
                    let markets = state.markets.read().await;
                    markets.get(&trade.token).map(|m| {
                        if trade.side == "UP" {
                            m.up_token_id.clone()
                        } else {
                            m.down_token_id.clone()
                        }
                    })
                };

                if let Some(tid) = token_id {
                    // 查询链上实际持仓
                    match query_token_balance(&tid).await {
                        Ok((balance, _redeemable)) => {
                            if balance >= 1.0 {
                                // 有持仓，更新为实际持仓量
                                if (balance - trade.shares).abs() > 0.01 {
                                    trade.shares = balance;
                                    trade.cost = balance * trade.buy_price; // 重新计算成本
                                }
                            }
                            // 链上余额不足时静默处理，等待官方结果
                        }
                        Err(e) => {
                            // 查询失败，静默处理（使用本地记录）
                            console::log_warning(format!(
                                "查询 {} {} 持仓失败: {}",
                                trade.token, trade.side, e
                            ));
                        }
                    }
                }
            }

            // 查询官方结算结果（这才是判断输赢的依据）
            let official_winner =
                fetch_official_outcome(&trade.token, trade.window_timestamp).await;

            let won = match &official_winner {
                Some(winner) => winner == &trade.side,
                None => {
                    // 如果无法获取官方结果，等待下次检查 - 更新表格
                    update_token_status(
                        &trade.token,
                        &trade.side,
                        trade.buy_price,
                        0.0,
                        0.0,
                        0.0,
                        0.0,
                        "等待结算",
                        "⏳",
                    );
                    continue;
                }
            };

            // 检查是否有之前的部分止损（realized_pnl != 0）
            let has_partial_stop_loss = trade.realized_pnl.abs() > 0.01;

            if won {
                let settle_value = trade.shares * 1.0; // 结算为 $1
                let settle_pnl = settle_value - trade.cost; // 本次结算盈亏

                // 🔧 记录结算事件
                trade.events.push(crate::arb_strategy::types::TradeEvent {
                    event_type: "settle_win".to_string(),
                    shares: trade.shares,
                    price: 1.0,
                    pnl: settle_pnl,
                    timestamp: chrono::Utc::now().timestamp(),
                    order_id: None,
                    tx_hash: None,
                });

                // 总利润 = 已实现盈亏 + 本次结算盈亏
                let total_profit = trade.realized_pnl + settle_pnl;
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

                trade.sell_price = Some(1.0);
                trade.profit = Some(total_profit);
                trade.profit_pct = Some(profit_pct);
                trade.settled_at = Some(chrono::Utc::now().timestamp());

                // 根据是否有部分止损设置状态
                if has_partial_stop_loss {
                    trade.status = TrendTradeStatus::PartialStopLossWon;
                } else {
                    trade.status = TrendTradeStatus::Won;
                }

                console::console_log(ConsoleEvent::Settle(SettleLogData {
                    token: trade.token.clone(),
                    side: trade.side.clone(),
                    won: true,
                    pnl: total_profit,
                    pnl_pct: profit_pct,
                }));

                let _ = state.log_tx.send(LogEvent::trade(
                    "🏆",
                    format!("官方结算 {} {} 赢!", trade.token, trade.side),
                    Some(format!("利润 ${:.2} ({:.1}%)", total_profit, profit_pct)),
                ));

                stats.total_trades += 1;
                if total_profit >= 0.0 {
                    stats.winning_trades += 1;
                } else {
                    stats.losing_trades += 1;
                }
                stats.total_invested += original_cost;
                stats.total_profit += total_profit;
            } else {
                let settle_pnl = -trade.cost; // 剩余仓位归零

                // 🔧 记录结算事件
                trade.events.push(crate::arb_strategy::types::TradeEvent {
                    event_type: "settle_loss".to_string(),
                    shares: trade.shares,
                    price: 0.0,
                    pnl: settle_pnl,
                    timestamp: chrono::Utc::now().timestamp(),
                    order_id: None,
                    tx_hash: None,
                });

                // 总利润 = 已实现盈亏 + 本次结算亏损
                let total_profit = trade.realized_pnl + settle_pnl;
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
                    -100.0
                };

                trade.sell_price = Some(0.0);
                trade.profit = Some(total_profit);
                trade.profit_pct = Some(profit_pct);
                trade.settled_at = Some(chrono::Utc::now().timestamp());

                let winner = official_winner.clone().unwrap_or("未知".to_owned());

                // 根据是否有部分止损设置状态
                if has_partial_stop_loss {
                    trade.status = TrendTradeStatus::PartialStopLossLost;
                } else {
                    trade.status = TrendTradeStatus::Lost;
                }

                console::console_log(ConsoleEvent::Settle(SettleLogData {
                    token: trade.token.clone(),
                    side: trade.side.clone(),
                    won: false,
                    pnl: total_profit,
                    pnl_pct: profit_pct,
                }));

                let _ = state.log_tx.send(LogEvent::error(
                    format!("官方结算 {} {} 输", trade.token, trade.side),
                    Some(format!("官方 {} 赢, 亏损 ${:.2}", winner, trade.cost)),
                ));

                stats.total_trades += 1;
                stats.losing_trades += 1;
                stats.total_invested += original_cost;
                stats.total_profit += total_profit;
            }
        }
    }

    // 从交易记录全量重算统计（唯一真相来源，消除增量更新漂移）
    *stats = recalculate_all_stats(&trades);

    // 持久化保存
    if let Err(e) = save_trades(&trades) {
        eprintln!("⚠️ 保存交易记录失败: {}", e);
    }
    if let Err(e) = save_stats(&stats) {
        eprintln!("⚠️ 保存统计数据失败: {}", e);
    }
}

async fn process_reverse_entries_15m(
    state: &Arc<AppState>,
    current_window: i64,
    window_end: i64,
    seconds_left: i64,
    config: &TrendStrategyConfig,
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
            let stats = state.strategy_stats.read().await;
            (config.total_capital + stats.total_profit).max(0.0)
        } else {
            let wallet_addr = state.wallet_address.read().await.clone();
            if let Some(addr) = wallet_addr {
                get_cached_usdc_balance(&addr, config.total_capital, true).await
            } else {
                console::log_warning("未获取交易钱包地址，真实交易本轮不下单".to_string());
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

    let orderbook = state.latest_orderbook.read().await.clone();
    let markets = state.markets.read().await.clone();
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
            "[反转] {} 顺势{} -> 反手买{} @ {:.0}¢",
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
                let mut trades = state.trend_trades.write().await;
                trades.push(trade.clone());
                let _ = save_trades(&trades);
            }
            let _ = state.trend_trade_tx.send(trade);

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

                crate::arb_strategy::clob_client::deduct_usdc_cache(actual_cost).await;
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
                    let mut trades = state.trend_trades.write().await;
                    trades.push(trade.clone());
                    let _ = save_trades(&trades);
                }
                let _ = state.trend_trade_tx.send(trade);

                already_invested.push(token.clone());
                *used_capital += actual_cost;
                remaining_window_cap -= actual_cost;
                cooldowns.insert(token.clone(), now_ts);
                buy_confirmations.remove(&token);

                let tid = asset_id;
                tokio::spawn(async move {
                    crate::arb_strategy::clob_client::invalidate_usdc_cache().await;
                    tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
                    let _ = crate::arb_strategy::clob_client::sync_conditional_balance(&tid).await;
                });
            }
            Err(e) => {
                let _ = state.log_tx.send(LogEvent::error(
                    format!("[反转] {} 下单失败", token),
                    Some(e),
                ));
            }
        }
    }
}

/// 启动趋势策略监控
pub async fn start_trend_strategy_monitor(state: Arc<AppState>) {
    // 🎨 初始化 Console 渲染器
    let console_rx = console::init_console();
    tokio::spawn(console::start_console_renderer(console_rx));

    console::log_info("📈 启动趋势策略监控...");

    // 记录每个窗口已投入的 token（避免重复投入同一个）
    let mut invested_tokens: HashMap<i64, Vec<String>> = HashMap::new();
    // 记录每个窗口已使用的资金
    let mut invested_amount: HashMap<i64, f64> = HashMap::new();
    // 反转策略独立的窗口持仓与资金
    let mut reverse_invested_tokens: HashMap<i64, Vec<String>> = HashMap::new();
    let mut reverse_invested_amount: HashMap<i64, f64> = HashMap::new();

    // 🔧 修复：从持久化的 trades 恢复 invested_tokens 状态，防止重启后重复买入
    {
        let trades = state.trend_trades.read().await;
        for trade in trades.iter() {
            // 只恢复 Holding 状态的交易（尚未结算的）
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
        if !invested_tokens.is_empty() {
            console::log_info("📦 从历史交易恢复投资状态");
            for (window, tokens) in &invested_tokens {
                let amount = invested_amount.get(window).unwrap_or(&0.0);
                console::log_info(format!(
                    "   窗口 {}: {:?} (已投入 ${:.2})",
                    window, tokens, amount
                ));
            }
        }
    }

    // Redeem 检查状态：记录每个窗口的检查次数
    // key = 窗口时间戳, value = 已检查次数 (0=未检查, 1=2分钟检查完成, 2=5分钟检查完成)
    let mut redeem_check_state: HashMap<i64, u8> = HashMap::new();

    // 日志节流状态
    let mut last_gap_log_time: i64 = 0; // 上次打印阈值日志的时间戳
    let mut last_gap_threshold: f64 = -1.0; // 上次打印的阈值值

    // 🔧 新增：WS 健康检查状态
    let mut last_ws_check: i64 = 0;

    // 📊 表格：跟踪上一个窗口时间戳
    let mut last_window_for_table: i64 = 0;

    // 买入确认计数器：token -> 连续满足买入条件的次数
    // 窗口切换时自动清零（因为 HashMap 会被 retain 清理旧窗口）
    let mut buy_confirmations: HashMap<String, u32> = HashMap::new();
    let mut reverse_buy_confirmations: HashMap<String, u32> = HashMap::new();
    let mut reverse_cooldowns: HashMap<String, i64> = HashMap::new();

    loop {
        tokio::time::sleep(Duration::from_millis(50)).await; // 50ms 轮询

        let config = state.trend_config.read().await.clone();
        let reverse_config = state.reverse_config.read().await.clone();

        let current_window = get_current_15min_window_timestamp();

        // 📊 窗口切换时重置表格和买入确认计数器
        if current_window != last_window_for_table {
            last_window_for_table = current_window;
            reset_status_table();
            buy_confirmations.clear();
            reverse_buy_confirmations.clear();
            reverse_cooldowns.clear();
        }
        let now = chrono::Utc::now().timestamp();

        // 更新窗口信息到表格
        let window_end = current_window + 15 * 60;
        let seconds_left = window_end - now;
        let window_time = chrono::DateTime::from_timestamp(current_window, 0)
            .map(|dt| dt.format("%H:%M").to_string())
            .unwrap_or("--:--".to_string());
        console::update_window(&window_time, seconds_left);

        // 🔧 修复5: WS 心跳检查（每 30 秒检查一次）
        if now - last_ws_check >= 30 {
            last_ws_check = now;
            let ws_last = state
                .ws_last_update
                .load(std::sync::atomic::Ordering::SeqCst);
            let ws_age_secs = (chrono::Utc::now().timestamp_millis() - ws_last) / 1000;

            if ws_age_secs > 60 {
                // WS 超过 60 秒没有更新，触发重连
                console::console_log(ConsoleEvent::WsEvent(WsLogData {
                    event_type: "reconnect".to_string(),
                    detail: format!("心跳超时 {}秒，触发重连", ws_age_secs),
                }));
                state
                    .ws_reconnect_requested
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                let _ = state.log_tx.send(LogEvent::warning(
                    "WS 心跳超时".to_string(),
                    Some(format!("{}秒无数据，自动重连", ws_age_secs)),
                ));
            } else if ws_age_secs > 45 {
                // 警告但不重连
                console::console_log(ConsoleEvent::WsEvent(WsLogData {
                    event_type: "delay".to_string(),
                    detail: format!("数据延迟 {}秒", ws_age_secs),
                }));
            }
        }
        let window_end = current_window + 15 * 60;
        let seconds_left = window_end - now;

        // 使用秒级精度判断触发时间（剩余 5 分钟 = 300 秒）
        let trigger_seconds = config.trigger_minutes_left as i64 * 60;

        // 计算当前窗口已经过去的时间（秒）
        let time_in_window = now - current_window;

        // === Redeem 自动检查逻辑（异步执行，不阻塞主循环）===
        // 根据配置的 redeem_interval_minutes 间隔检查
        let redeem_interval_secs = config.redeem_interval_minutes as i64 * 60;
        let check_count = *redeem_check_state.get(&current_window).unwrap_or(&0);

        // 判断是否需要触发 Redeem 检查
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

        // 🚀 异步执行 Redeem 检查（不阻塞主循环）
        // 🔧 使用 compare_exchange 防止 TOCTOU 竞态
        if should_redeem
            && REDEEM_RUNNING
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            // 更新检查计数（立即更新，防止重复触发）
            let new_count = check_count + 1;
            redeem_check_state.insert(current_window, new_count);

            tokio::spawn(async move {
                console::log_info(format!("🔍 Redeem 检查 #{}", new_count));
                let (positions, redeemed, value) = auto_check_and_redeem().await;

                // 发送 Redeem 日志
                console::console_log(ConsoleEvent::Redeem(RedeemLogData {
                    positions,
                    redeemed,
                    value,
                }));

                // 释放锁
                REDEEM_RUNNING.store(false, Ordering::SeqCst);
            });
        }

        // 清理旧的检查记录（只保留最近 3 个窗口）
        let oldest_to_keep = current_window - 3 * 15 * 60;
        redeem_check_state.retain(|&window, _| window >= oldest_to_keep);

        // === 结算检查（异步执行，不阻塞主循环）===
        // 🚀 每秒最多执行一次结算检查，避免频繁阻塞
        // 🔧 使用 compare_exchange 防止 TOCTOU 竞态
        if SETTLE_RUNNING
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            let state_clone = state.clone();
            tokio::spawn(async move {
                check_and_settle_trades(&state_clone, current_window).await;
                SETTLE_RUNNING.store(false, Ordering::SeqCst);
            });
        }

        // 获取价格数据（用于广播价差状态）
        let price_to_beat = state.price_to_beat.read().await.clone();
        let current_prices = state.current_prices.read().await.clone();

        process_reverse_entries_15m(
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

        // 无论是否在触发窗口，都广播价差状态到前端和 console（每秒更新一次）
        let current_gap_threshold =
            calculate_dynamic_price_gap(&config, seconds_left.max(0) as u64);
        let threshold_change = (current_gap_threshold - last_gap_threshold).abs();
        let time_since_log = now - last_gap_log_time;

        if time_since_log >= 1 || threshold_change >= 0.0001 || last_gap_threshold < 0.0 {
            last_gap_log_time = now;
            last_gap_threshold = current_gap_threshold;

            // 更新窗口时间信息到 console
            let window_time = chrono::DateTime::from_timestamp(current_window, 0)
                .map(|dt| dt.format("%H:%M").to_string())
                .unwrap_or_else(|| "??:??".to_string());
            console::update_window(&window_time, seconds_left);

            // 广播价格差距状态到前端 + 更新 console 表格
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

                    // 更新 console 状态表格
                    let status_text = if seconds_left > trigger_seconds {
                        "等待窗口"
                    } else if is_qualified {
                        "符合条件"
                    } else {
                        "差距不足"
                    };
                    let emoji = if seconds_left > trigger_seconds {
                        "⚪"
                    } else if is_qualified {
                        "🎯"
                    } else {
                        "⏳"
                    };
                    update_token_status(
                        token,
                        side,
                        0.0,
                        price_gap,
                        current_gap_threshold,
                        current,
                        ptb,
                        status_text,
                        emoji,
                    );

                    // 广播到前端
                    if config.price_gap_dynamic {
                        let gap_status = GapStatusUpdate {
                            token: token.to_string(),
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
        }

        if !config.enabled {
            continue;
        }

        // 不在触发窗口内，跳过下单逻辑
        if seconds_left > trigger_seconds {
            continue;
        }

        let minutes_left = seconds_left / 60;
        let secs_in_min = seconds_left % 60;

        // 获取本窗口已投入的 token 列表和已使用资金
        let already_invested = invested_tokens.entry(current_window).or_default();
        let used_capital = invested_amount.entry(current_window).or_insert(0.0);

        // 获取可用总资金（use_all_balance 模式会查询实际余额）
        // 🚀 优化：使用缓存余额，不阻塞主循环
        // 注意：in_trigger_window = true 时用短缓存（3秒），确保资金分配准确
        let in_trigger_window = seconds_left <= trigger_seconds;
        let total_available = if config.use_all_balance {
            // 查询钱包余额（模拟模式使用虚拟余额）
            if config.paper_trading {
                // 模拟模式：使用 total_capital 作为基础，加上历史盈利
                let stats = state.strategy_stats.read().await;
                (config.total_capital + stats.total_profit).max(0.0)
            } else {
                // 真实模式：使用缓存的余额（后台异步更新）
                let wallet_addr = state.wallet_address.read().await.clone();
                if let Some(addr) = wallet_addr {
                    get_cached_usdc_balance(&addr, config.total_capital, in_trigger_window).await
                } else {
                    config.total_capital
                }
            }
        } else {
            config.total_capital
        };

        let remaining_capital = total_available - *used_capital;

        // 如果资金已用完，跳过
        if remaining_capital <= 0.0 {
            continue;
        }

        // 获取最新订单簿数据（price_to_beat 和 current_prices 已在前面获取）
        let orderbook = state.latest_orderbook.read().await.clone();

        // 收集符合条件的**新**交易机会（排除已投入的 token）
        let mut opportunities: Vec<(String, String, f64)> = Vec::new(); // (token, side, price)

        // 计算当前的动态价格差距阈值（触发窗口内打印日志）
        let current_gap_threshold =
            calculate_dynamic_price_gap(&config, seconds_left.max(0) as u64);
        let gap_enabled = current_gap_threshold > 0.0 || config.price_gap_dynamic;

        // 触发窗口内打印日志（节流：每 10 秒或阈值变动超过 0.01%）
        // 注意：移除高频日志，表格已经显示实时状态
        let _ = (gap_enabled, last_gap_log_time, config.price_gap_dynamic); // 保留变量避免警告

        for token in ["BTC", "ETH", "SOL", "XRP"] {
            if config.disabled_tokens.iter().any(|t| t == token) {
                continue;
            }
            // 检查是否已投入
            let is_invested = already_invested.contains(&token.to_owned());

            if let Some(token_books) = orderbook.get(token) {
                // 获取 UP 和 DOWN 的最新价格和卖盘情况
                let up_book = token_books.get("UP");
                let down_book = token_books.get("DOWN");

                // 🔧 根据配置选择限价单价格模式
                // - "ask": 使用 best_ask（卖盘最低价），立即成交但价格较高
                // - "bid": 使用 best_bid（买盘最高价），挂单等待，可能更便宜
                let use_bid_price = config.limit_price_mode == "bid";

                let (up_price, down_price) = if use_bid_price {
                    // 使用 best_bid 挂单（可能拿到更好价格）
                    let up = up_book.and_then(|b| b.best_bid).unwrap_or(0.0);
                    let down = down_book.and_then(|b| b.best_bid).unwrap_or(0.0);
                    (up, down)
                } else {
                    // 使用 best_ask 吃单（立即成交）
                    let up = up_book.and_then(|b| b.best_ask).unwrap_or(0.0);
                    let down = down_book.and_then(|b| b.best_ask).unwrap_or(0.0);
                    (up, down)
                };

                // 检查是否有卖盘（asks），没有卖盘就无法买入
                let up_has_asks = up_book.and_then(|b| b.best_ask).unwrap_or(0.0) > 0.0;
                let down_has_asks = down_book.and_then(|b| b.best_ask).unwrap_or(0.0) > 0.0;

                // 买入阈值和最大价格
                let min_threshold = config.buy_threshold;
                let max_threshold = config.max_buy_price;

                // 获取 Chainlink 价格数据
                let current_chainlink = *current_prices.get(token).unwrap_or(&0.0);
                let ptb = *price_to_beat.get(token).unwrap_or(&0.0);
                let price_gap = if ptb > 0.0 {
                    (current_chainlink - ptb).abs() / ptb
                } else {
                    0.0
                };

                // 已持仓：显示持仓状态，不参与买入
                if is_invested {
                    // 判断持仓方向
                    let side = if up_price > down_price { "UP" } else { "DOWN" };
                    let price = up_price.max(down_price);
                    update_token_status(
                        token,
                        side,
                        price,
                        price_gap,
                        current_gap_threshold,
                        current_chainlink,
                        ptb,
                        "已持仓",
                        "✅",
                    );
                    continue;
                }

                // 判断候选方向和价格
                let candidate: Option<(&str, f64)> = if up_price > min_threshold
                    && up_price <= max_threshold
                    && up_price > down_price
                {
                    if !up_has_asks {
                        update_token_status(
                            token,
                            "UP",
                            up_price,
                            price_gap,
                            current_gap_threshold,
                            current_chainlink,
                            ptb,
                            "无卖盘",
                            "⚠️",
                        );
                        buy_confirmations.remove(&token.to_string());
                        continue;
                    }
                    if gap_enabled {
                        if price_gap < current_gap_threshold {
                            update_token_status(
                                token,
                                "UP",
                                up_price,
                                price_gap,
                                current_gap_threshold,
                                current_chainlink,
                                ptb,
                                "差距不足",
                                "⏸️",
                            );
                            buy_confirmations.remove(&token.to_string());
                            continue;
                        }
                        if current_chainlink <= ptb {
                            update_token_status(
                                token,
                                "UP",
                                up_price,
                                price_gap,
                                current_gap_threshold,
                                current_chainlink,
                                ptb,
                                "方向错",
                                "⏸️",
                            );
                            buy_confirmations.remove(&token.to_string());
                            continue;
                        }
                    }
                    Some(("UP", up_price))
                } else if down_price > min_threshold
                    && down_price <= max_threshold
                    && down_price > up_price
                {
                    if !down_has_asks {
                        update_token_status(
                            token,
                            "DOWN",
                            down_price,
                            price_gap,
                            current_gap_threshold,
                            current_chainlink,
                            ptb,
                            "无卖盘",
                            "⚠️",
                        );
                        buy_confirmations.remove(&token.to_string());
                        continue;
                    }
                    if gap_enabled {
                        if price_gap < current_gap_threshold {
                            update_token_status(
                                token,
                                "DOWN",
                                down_price,
                                price_gap,
                                current_gap_threshold,
                                current_chainlink,
                                ptb,
                                "差距不足",
                                "⏸️",
                            );
                            buy_confirmations.remove(&token.to_string());
                            continue;
                        }
                        if current_chainlink >= ptb {
                            update_token_status(
                                token,
                                "DOWN",
                                down_price,
                                price_gap,
                                current_gap_threshold,
                                current_chainlink,
                                ptb,
                                "方向错",
                                "⏸️",
                            );
                            buy_confirmations.remove(&token.to_string());
                            continue;
                        }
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
                            update_token_status(
                                token,
                                side,
                                price,
                                price_gap,
                                current_gap_threshold,
                                current_chainlink,
                                ptb,
                                "🎯确认买入",
                                "🎯",
                            );
                        } else {
                            update_token_status(
                                token,
                                side,
                                price,
                                price_gap,
                                current_gap_threshold,
                                current_chainlink,
                                ptb,
                                &format!("确认中 {}/{}", count, config.buy_confirm_count),
                                "⏳",
                            );
                        }
                    }
                    None => {
                        buy_confirmations.remove(&token.to_string());
                        if up_price > max_threshold || down_price > max_threshold {
                            update_token_status(
                                token,
                                "-",
                                up_price.max(down_price),
                                price_gap,
                                current_gap_threshold,
                                current_chainlink,
                                ptb,
                                "价格过高",
                                "⚠️",
                            );
                        } else {
                            update_token_status(
                                token,
                                "-",
                                up_price.max(down_price),
                                price_gap,
                                current_gap_threshold,
                                current_chainlink,
                                ptb,
                                "等待信号",
                                "⚪",
                            );
                        }
                    }
                }
            } else {
                // 没有订单簿数据：显示等待状态
                let current_chainlink = *current_prices.get(token).unwrap_or(&0.0);
                let ptb = *price_to_beat.get(token).unwrap_or(&0.0);
                let price_gap = if ptb > 0.0 {
                    (current_chainlink - ptb).abs() / ptb
                } else {
                    0.0
                };
                update_token_status(
                    token,
                    "-",
                    0.0,
                    price_gap,
                    current_gap_threshold,
                    current_chainlink,
                    ptb,
                    "无数据",
                    "⚪",
                );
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

        // 获取市场数据
        let markets = state.markets.read().await.clone();

        // 🚀 并行下单优化：准备所有订单参数
        let window_end_time = chrono::DateTime::from_timestamp(window_end, 0)
            .map(|dt| dt.format("%H:%M UTC").to_string())
            .unwrap_or_default();

        // 构建订单任务列表
        struct OrderTask {
            token: String,
            side: String,
            price: f64,
            trade_amount: f64,
            shares: f64,
            market: Option<MarketData>,
            asset_id: String,
        }

        let mut order_tasks: Vec<OrderTask> = Vec::new();
        let mut reserved_capital = 0.0f64;

        for (i, (token, side, price)) in opportunities.iter().enumerate() {
            let available = remaining_capital - reserved_capital;
            if available < 1.0 {
                break;
            }
            let trade_amount = trade_amounts[i].min(available);
            let shares = (trade_amount / price * 100.0).floor() / 100.0;

            let (market, asset_id) = if let Some(m) = markets.get(token) {
                // 验证市场数据是当前窗口的
                let market_window = m.event_start_timestamp.map(|ts| ts / 1000).unwrap_or(0);
                if market_window != current_window {
                    console::log_warning(format!("{} 市场数据过期，跳过", token));
                    continue;
                }
                let aid = if side == "UP" {
                    m.up_token_id.clone()
                } else {
                    m.down_token_id.clone()
                };
                (Some(m.clone()), aid)
            } else {
                (None, String::new())
            };

            order_tasks.push(OrderTask {
                token: token.clone(),
                side: side.clone(),
                price: *price,
                trade_amount,
                shares,
                market,
                asset_id,
            });
            reserved_capital += trade_amount;
        }

        if order_tasks.is_empty() {
            continue;
        }

        // 🚀 批量下单优化：构建+签名并行，提交合并为一次 HTTP 请求
        if !config.paper_trading {
            console::log_info(format!("🚀 批量下单: {} 个币种", order_tasks.len()));

            let order_type_cfg = config.order_type.clone();

            // Step 1: 同步 pUSD 余额（仅一次）
            if let Err(e) = crate::arb_strategy::clob_client::sync_usdc_balance().await {
                console::log_error(format!("pUSD 余额同步失败: {}", e));
                continue;
            }

            // Step 2: 并行构建 + 签名所有订单
            let build_futures: Vec<_> = order_tasks
                .iter()
                .map(|task| {
                    let market = task.market.clone();
                    let side = task.side.clone();
                    let trade_amount = task.trade_amount;
                    let price = task.price;
                    let token = task.token.clone();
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
                        let trade_decimal = polymarket_client_sdk_v2::types::Decimal::from_str(
                            &format!("{:.2}", truncated_amount),
                        )
                        .map_err(|e| (token.clone(), format!("金额格式错误: {}", e)))?;
                        let trade_budget = polymarket_client_sdk_v2::types::Decimal::from_str(
                            &format!("{:.6}", trade_amount),
                        )
                        .map_err(|e| (token.clone(), format!("金额格式错误: {}", e)))?;

                        use crate::arb_strategy::types::OrderType as StratOrderType;
                        let signed_result = match order_type_cfg {
                            StratOrderType::Market => {
                                let wp = Some(price).map(|p| {
                                    let wp = (p * 100.0).ceil() / 100.0;
                                    polymarket_client_sdk_v2::types::Decimal::from_str(&format!(
                                        "{:.2}",
                                        wp
                                    ))
                                    .unwrap_or(
                                        polymarket_client_sdk_v2::types::Decimal::from_str("0.99")
                                            .unwrap(),
                                    )
                                });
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
                                let price_dec = polymarket_client_sdk_v2::types::Decimal::from_str(
                                    &format!("{:.4}", truncated_price),
                                )
                                .map_err(|e| (token.clone(), format!("价格错误: {}", e)))?;
                                let shares_dec =
                                    polymarket_client_sdk_v2::types::Decimal::from_str(&format!(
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
                            Ok((signed, _tid)) => Ok((token, side, price, trade_amount, signed)),
                            Err(e) => Err((token, e)),
                        }
                    }
                })
                .collect();

            let build_results = join_all(build_futures).await;

            // 收集成功构建的订单，记录失败的
            let mut signed_orders = Vec::new();
            let mut order_meta = Vec::new(); // 与 signed_orders 一一对应的元数据
            let mut build_failures = Vec::new();

            for (idx, result) in build_results.into_iter().enumerate() {
                match result {
                    Ok((token, side, price, trade_amount, signed)) => {
                        signed_orders.push(signed);
                        order_meta.push((idx, token, side, price, trade_amount));
                    }
                    Err((token, e)) => {
                        build_failures.push((token.clone(), e.clone()));
                        console::log_error(format!("构建订单失败: {} - {}", token, e));
                    }
                }
            }

            // Step 3: 一次性批量提交所有签名订单
            let results: Vec<
                Result<
                    (
                        String,
                        String,
                        f64,
                        f64,
                        crate::arb_strategy::types::TradeResult,
                    ),
                    (String, String),
                >,
            > = if signed_orders.is_empty() {
                Vec::new()
            } else {
                console::log_info(format!("📦 批量提交 {} 个订单", signed_orders.len()));
                match crate::arb_strategy::clob_client::post_signed_orders(signed_orders).await {
                    Ok(responses) => responses
                        .into_iter()
                        .enumerate()
                        .map(|(i, resp)| {
                            let (_, ref token, ref side, price, trade_amount) = order_meta[i];
                            let is_on_chain = !resp.transaction_hashes.is_empty();
                            let filled_shares: f64 =
                                resp.taking_amount.to_string().parse().unwrap_or(0.0);
                            let filled_amount: f64 =
                                resp.making_amount.to_string().parse().unwrap_or(0.0);

                            if !resp.success {
                                return Err((
                                    token.clone(),
                                    format!(
                                        "订单被拒: {}",
                                        resp.error_msg.as_deref().unwrap_or("unknown")
                                    ),
                                ));
                            }

                            let (final_shares, final_amount) =
                                if filled_shares < 0.01 && is_on_chain {
                                    let est_price = price;
                                    (
                                        (trade_amount / est_price * 100.0).floor() / 100.0,
                                        trade_amount,
                                    )
                                } else {
                                    (filled_shares, filled_amount)
                                };

                            Ok((
                                token.clone(),
                                side.clone(),
                                price,
                                trade_amount,
                                crate::arb_strategy::types::TradeResult {
                                    order_id: resp.order_id,
                                    status: resp.status,
                                    filled_shares: final_shares,
                                    filled_amount: final_amount,
                                    is_on_chain,
                                    transaction_hashes: resp
                                        .transaction_hashes
                                        .iter()
                                        .map(|h| format!("{h}"))
                                        .collect(),
                                },
                            ))
                        })
                        .collect(),
                    Err(e) => {
                        console::log_error(format!("批量提交失败: {}", e));
                        order_meta
                            .iter()
                            .map(|(_, token, _, _, _)| Err((token.clone(), e.clone())))
                            .collect()
                    }
                }
            };

            // 处理所有订单结果
            for result in results.into_iter() {
                match result {
                    Ok((token, side, price, trade_amount, trade_result)) => {
                        let task = order_tasks.iter().find(|t| t.token == token).unwrap();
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
                            actual_shares = task.shares;
                            actual_cost = trade_amount;
                            console::log_info(format!(
                                "限价单挂出: {} {} ${:.2} @ {:.0}¢",
                                token,
                                side,
                                actual_cost,
                                price * 100.0
                            ));
                        } else if actual_shares < task.shares * 0.9 {
                            console::log_warning(format!(
                                "部分成交: {} {} {:.2}/{:.2} shares",
                                token, side, actual_shares, task.shares
                            ));
                        } else {
                            console::console_log(ConsoleEvent::Trade(TradeLogData {
                                is_paper: false,
                                action: "BUY".to_string(),
                                token: token.clone(),
                                side: side.clone(),
                                price,
                                shares: actual_shares,
                                cost: actual_cost,
                                order_id: Some(trade_result.order_id.clone()),
                            }));
                        }

                        // 成交量太少，跳过记录
                        if actual_shares < 1.0 {
                            console::log_warning(format!("{} {} 成交量太少，跳过", token, side));
                            continue;
                        }

                        // 记录已投入的 token 和资金
                        already_invested.push(token.clone());
                        *used_capital += actual_cost;
                        crate::arb_strategy::clob_client::deduct_usdc_cache(actual_cost).await;

                        // 生成事件 slug
                        let slug_prefix = match token.as_str() {
                            "BTC" => "btc-updown-15m",
                            "ETH" => "eth-updown-15m",
                            "SOL" => "sol-updown-15m",
                            "XRP" => "xrp-updown-15m",
                            _ => "unknown",
                        };
                        let event_slug = format!("{}-{}", slug_prefix, current_window);

                        // 🔧 计算部分成交的剩余挂单
                        let pending_shares = if actual_shares < task.shares * 0.99 {
                            task.shares - actual_shares
                        } else {
                            0.0
                        };
                        // 如果有剩余挂单，保持 buy_pending = true 以便继续跟踪
                        let should_track_pending = is_live || pending_shares > 0.5;

                        // 🔧 使用实际成交均价（与反转策略一致）
                        let avg_price = if actual_shares > 0.0 && actual_cost > 0.01 {
                            actual_cost / actual_shares
                        } else {
                            price
                        };

                        // 创建交易记录
                        let trade = TrendTradeRecord {
                            id: trade_result.order_id.clone(),
                            token: token.clone(),
                            side: side.clone(),
                            strategy_mode: "trend".to_string(),
                            signal_side: None,
                            window_timestamp: current_window,
                            buy_price: avg_price,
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
                            asset: task.asset_id.clone(),
                            buy_pending: should_track_pending,
                            pending_sell_order_id: None,
                            pending_sell_created_at: None,
                            tx_hashes: trade_result.transaction_hashes.clone(),
                            events: Vec::new(),
                            realized_pnl: 0.0,
                            original_shares: task.shares,
                            pending_shares,
                        };

                        // 推送买入日志
                        let buy_msg =
                            format!("💰 真实买入 {} {} @ {:.0}¢", token, side, price * 100.0);
                        let buy_detail =
                            format!("数量: {:.2} 股, 成本: ${:.2}", actual_shares, actual_cost);
                        let _ = state
                            .log_tx
                            .send(LogEvent::trade("💰", buy_msg, Some(buy_detail)));

                        // 保存交易记录
                        {
                            let mut trades = state.trend_trades.write().await;
                            trades.push(trade.clone());
                            let _ = save_trades(&trades);
                        }

                        // 广播交易
                        let _ = state.trend_trade_tx.send(trade);

                        // 🚀 立即扣减本地余额缓存（比异步更新更准确）
                        deduct_balance_cache(actual_cost).await;

                        // 异步同步 CLOB 余额
                        let tid = task.asset_id.clone();
                        tokio::spawn(async move {
                            crate::arb_strategy::clob_client::invalidate_usdc_cache().await;
                            tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
                            let _ =
                                crate::arb_strategy::clob_client::sync_conditional_balance(&tid)
                                    .await;
                        });
                    }
                    Err((token, e)) => {
                        console::log_error(format!("交易失败: {} - {}", token, e));
                    }
                }
            }

            // 报告构建阶段的失败
            for (token, e) in &build_failures {
                console::log_error(format!("交易失败: {} - {}", token, e));
            }

            console::log_info(format!("🏁 下单完成: {} 个币种", already_invested.len()));
        } else {
            // 模拟交易模式：直接记录
            for task in &order_tasks {
                let actual_shares = task.shares;
                let actual_cost = task.trade_amount;

                already_invested.push(task.token.clone());
                *used_capital += actual_cost;

                let slug_prefix = match task.token.as_str() {
                    "BTC" => "btc-updown-15m",
                    "ETH" => "eth-updown-15m",
                    "SOL" => "sol-updown-15m",
                    "XRP" => "xrp-updown-15m",
                    _ => "unknown",
                };
                let event_slug = format!("{}-{}", slug_prefix, current_window);

                let trade = TrendTradeRecord {
                    id: uuid::Uuid::new_v4().to_string(),
                    token: task.token.clone(),
                    side: task.side.clone(),
                    strategy_mode: "trend".to_string(),
                    signal_side: None,
                    window_timestamp: current_window,
                    buy_price: task.price,
                    sell_price: None,
                    shares: actual_shares,
                    cost: actual_cost,
                    profit: None,
                    profit_pct: None,
                    status: TrendTradeStatus::Holding,
                    is_paper: true,
                    created_at: chrono::Utc::now().timestamp(),
                    settled_at: None,
                    window_end_time: window_end_time.clone(),
                    event_slug,
                    asset: task.asset_id.clone(),
                    buy_pending: false,
                    pending_sell_order_id: None,
                    pending_sell_created_at: None,
                    tx_hashes: Vec::new(),
                    events: Vec::new(),
                    realized_pnl: 0.0,
                    original_shares: actual_shares,
                    pending_shares: 0.0,
                };

                console::console_log(ConsoleEvent::Trade(TradeLogData {
                    is_paper: true,
                    action: "BUY".to_string(),
                    token: task.token.clone(),
                    side: task.side.clone(),
                    price: task.price,
                    shares: actual_shares,
                    cost: actual_cost,
                    order_id: None,
                }));
                let _ = (minutes_left, secs_in_min); // 保留变量避免警告

                let buy_msg = format!(
                    "🎭 模拟买入 {} {} @ {:.0}¢",
                    task.token,
                    task.side,
                    task.price * 100.0
                );
                let buy_detail =
                    format!("数量: {:.2} 股, 成本: ${:.2}", actual_shares, actual_cost);
                let _ = state
                    .log_tx
                    .send(LogEvent::trade("🎭", buy_msg, Some(buy_detail)));

                {
                    let mut trades = state.trend_trades.write().await;
                    trades.push(trade.clone());
                    let _ = save_trades(&trades);
                }

                let _ = state.trend_trade_tx.send(trade);
            }
        }

        // 清理旧窗口记录（保留最近 1 小时）
        invested_tokens.retain(|&w, _| w > current_window - 3600);
        invested_amount.retain(|&w, _| w > current_window - 3600);
        reverse_invested_tokens.retain(|&w, _| w > current_window - 3600);
        reverse_invested_amount.retain(|&w, _| w > current_window - 3600);
    }
}
