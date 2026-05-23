//! 交易执行模块
//!
//! 支持 Polymarket CLOB v2 认证：
//! 1. **Deposit Wallet**（推荐）- 使用 PRIVATE_KEY + DEPOSIT_WALLET_ADDRESS，签名类型为 Poly1271
//! 2. **EOA** - 仅需 PRIVATE_KEY，自动派生 L2 API key
//!
//! 当前配置：检测到 DEPOSIT_WALLET_ADDRESS 时使用 Poly1271，否则使用 EOA
//!
//! 优化：使用缓存的 CLOB 客户端，避免每次交易重新认证

use alloy::primitives::U256;
use polymarket_client_sdk_v2::clob::types::{OrderStatusType, Side};
use polymarket_client_sdk_v2::data::Client as DataClient;
use polymarket_client_sdk_v2::data::types::request::PositionsRequest;
use polymarket_client_sdk_v2::types::Decimal;
use std::str::FromStr;

use crate::arb_strategy::clob_client;
use crate::arb_strategy::types::{MarketData, OrderType, TradeResult};

/// 查询指定 token 的持仓数量
/// 返回 (持仓数量, 是否可 redeem)
pub async fn query_token_balance(token_id: &str) -> Result<(f64, bool), String> {
    let address = clob_client::configured_trading_wallet_address().await?;
    let data_client = DataClient::default();

    let request = PositionsRequest::builder().user(address).build();

    let positions = data_client
        .positions(&request)
        .await
        .map_err(|e| format!("查询持仓失败: {}", e))?;

    // 查找匹配的 token
    let token_id_u256 = U256::from_str(token_id).map_err(|e| format!("无效的 token_id: {}", e))?;
    for position in positions {
        if position.asset == token_id_u256 {
            let size: f64 = position.size.to_string().parse().unwrap_or(0.0);
            return Ok((size, position.redeemable));
        }
    }

    Ok((0.0, false))
}

/// 查询持仓（优先从 WebSocket 缓存读取）
///
/// 对于高频场景，优先从 WS 缓存读取持仓数量。
/// 缓存在 60 秒内有效（有定期校准任务）。
/// 如果需要 redeemable 状态，仍需调用 query_token_balance。
///
/// 返回 (持仓数量, 是否从缓存)
#[allow(dead_code)]
pub fn query_token_balance_cached(
    state: &std::sync::Arc<crate::arb_strategy::state::AppState>,
    token_id: &str,
) -> Option<f64> {
    use std::sync::atomic::Ordering;

    // 检查缓存有效性（60秒内同步过）
    let last_sync = state.positions_last_sync.load(Ordering::SeqCst);
    let now = chrono::Utc::now().timestamp_millis();

    if last_sync > 0 && (now - last_sync) < 60_000 {
        // 缓存有效，直接返回
        if let Some(balance) = state.positions_cache.get(token_id) {
            return Some(*balance);
        }
    }

    // 缓存无效或未命中
    None
}

/// 执行真实交易（买入）
///
/// 使用 Builder API 模式（需要 BUILDER_* 环境变量）
/// L2 凭证由 SDK 自动从私钥派生，Builder 凭证使用环境变量
///
/// 返回 TradeResult，包含订单状态和实际成交信息：
/// - order_id: 订单 ID
/// - status: 订单状态 (Matched 才算真正成交)
/// - filled_shares: 实际成交数量
/// - filled_amount: 实际成交金额
/// - is_on_chain: 是否已上链
///
/// 参数:
/// - market: 市场数据
/// - side: "UP" 或 "DOWN"
/// - amount: 投入金额 (pUSD)
/// - order_type: 订单类型 (Market 或 Limit)
/// - price: 限价单价格 (仅限价单使用)
#[allow(dead_code)]
pub async fn execute_real_trade(
    market: &MarketData,
    side: &str,
    amount: f64,
    order_type: &OrderType,
    price: Option<f64>,
) -> Result<TradeResult, String> {
    // 同步 pUSD（Collateral）到 CLOB allowance，避免 not enough balance/allowance
    if crate::arb_strategy::onchainos_executor::enabled() {
        println!("🔁 使用 OnchainOS polymarket-plugin 下单入口，跳过 SDK CLOB pUSD 预检查");
    } else {
        let base_allowance = clob_client::sync_usdc_balance().await?;

        let Some(usdc_bal) = base_allowance else {
            return Err("无法确认 CLOB pUSD 可用余额，已阻止真实下单".to_string());
        };
        if usdc_bal + 1e-6 < amount {
            return Err(format!(
                "pUSD 可用余额不足 (CLOB {:.2} < 需要 {:.2})",
                usdc_bal, amount
            ));
        }
    }

    // 获取 token ID
    let token_id = if side == "UP" {
        &market.up_token_id
    } else {
        &market.down_token_id
    };

    // 计算购买金额（向下截断到 2 位小数）
    let truncated_amount = (amount * 100.0).floor() / 100.0;
    let trade_amount = Decimal::from_str(&format!("{:.2}", truncated_amount))
        .map_err(|e| format!("金额格式错误: {}", e))?;
    let trade_budget =
        Decimal::from_str(&format!("{:.6}", amount)).map_err(|e| format!("金额格式错误: {}", e))?;

    // 根据订单类型提交订单
    let result = match order_type {
        OrderType::Market => {
            // 滑点保护：使用 max_buy_price 或 price 作为最高可接受价格
            let worst_price = price.map(|p| {
                let wp = (p * 100.0).ceil() / 100.0; // 向上取整到 2 位小数
                Decimal::from_str(&format!("{:.2}", wp))
                    .unwrap_or(Decimal::from_str("0.99").unwrap())
            });
            clob_client::submit_market_order(
                token_id,
                Side::Buy,
                trade_amount,
                worst_price,
                trade_budget,
            )
            .await?
        }
        OrderType::Limit => {
            // 限价单需要 price 参数
            let order_price = price.ok_or("限价单需要指定价格")?;
            // 🔧 价格截断到 4 位小数（与卖单一致，使用 floor 而非 format 四舍五入）
            let shares = (amount / order_price * 100.0).floor() / 100.0;
            let truncated_price = (order_price * 10000.0).floor() / 10000.0;
            let order_price_decimal = Decimal::from_str(&format!("{:.4}", truncated_price))
                .map_err(|e| format!("价格格式错误: {}", e))?;
            let shares_decimal = Decimal::from_str(&format!("{:.2}", shares))
                .map_err(|e| format!("数量格式错误: {}", e))?;

            clob_client::submit_limit_order(
                token_id,
                Side::Buy,
                order_price_decimal,
                shares_decimal,
            )
            .await?
        }
    };

    // 解析订单状态和成交信息
    // BUY 订单: makingAmount = pUSD（你花的），takingAmount = shares（你得到的）
    let tx_hashes: Vec<String> = result
        .transaction_hashes
        .iter()
        .map(|h| format!("{h}"))
        .collect();
    let is_on_chain = !tx_hashes.is_empty();
    let filled_shares: f64 = result.taking_amount.to_string().parse().unwrap_or(0.0);
    let filled_amount: f64 = result.making_amount.to_string().parse().unwrap_or(0.0);

    // 检查订单状态
    // Polymarket 订单状态:
    // - Live: 挂单中，等待撮合（限价单常见）
    // - Matched: 已撮合成交
    // - Canceled: 已取消
    // - Unmatched: 未匹配（无对手盘）
    // - Delayed: 延迟处理
    // 如果 Matched 但 API 返回 0 值，用预计值作为安全回退
    let (final_shares, final_amount) = if filled_shares < 0.01 && is_on_chain {
        let est_price = price.unwrap_or(0.5);
        let est_shares = (amount / est_price * 100.0).floor() / 100.0;
        let est_amount = amount;
        println!(
            "⚠️ API 返回 filled=0 但有链上交易，使用预计值: shares={:.2}, cost={:.2}",
            est_shares, est_amount
        );
        (est_shares, est_amount)
    } else {
        (filled_shares, filled_amount)
    };

    match result.status {
        OrderStatusType::Matched => {
            if !is_on_chain {
                println!(
                    "⚠️ 订单显示 Matched 但无链上交易: order_id={}",
                    result.order_id
                );
            }
            Ok(TradeResult {
                order_id: result.order_id,
                status: result.status,
                filled_shares: final_shares,
                filled_amount: final_amount,
                is_on_chain,
                transaction_hashes: tx_hashes,
            })
        }
        OrderStatusType::Live => {
            // 限价单已挂出，等待成交
            // 对于市价单来说，Live 状态意味着部分成交或等待处理
            if *order_type == OrderType::Limit {
                println!(
                    "📋 限价单已挂出，等待成交: order_id={}, filled={:.2}/{:.2}",
                    result.order_id,
                    filled_shares,
                    amount / price.unwrap_or(1.0)
                );

                // 🔧 修复：Live 状态也返回成功，让调用者追踪这个订单
                // 调用者通过 status == Live 判断是否需要后续轮询
                Ok(TradeResult {
                    order_id: result.order_id,
                    status: result.status, // Live 状态，调用者需要追踪
                    filled_shares,         // 可能为 0 或部分成交
                    filled_amount,
                    is_on_chain,
                    transaction_hashes: tx_hashes,
                })
            } else {
                // 市价单处于 Live 状态异常
                Err(format!(
                    "市价单未完全成交: status=Live, filled_shares={:.2}, order_id={}",
                    filled_shares, result.order_id
                ))
            }
        }
        OrderStatusType::Unmatched => Err(format!(
            "订单无对手盘: status=Unmatched, order_id={} (市场可能流动性不足)",
            result.order_id
        )),
        OrderStatusType::Canceled => Err(format!("订单已取消: order_id={}", result.order_id)),
        _ => Err(format!(
            "订单状态异常: status={:?}, success={}, order_id={}",
            result.status, result.success, result.order_id
        )),
    }
}

/// 执行真实卖出（通过 token_id 和数量）
/// 会先检查 token 余额，余额不足时返回错误
///
/// 参数:
/// - token_id: 代币 ID
/// - shares: 卖出数量
/// - price: 卖出价格
/// - expiry_minutes: 可选的订单过期时间（分钟），默认 5 分钟（卖出应更快过期）
pub async fn execute_real_sell(token_id: &str, shares: f64, price: f64) -> Result<String, String> {
    execute_real_sell_with_expiry(token_id, shares, price, Some(5)).await
}

/// 执行真实卖出（带自定义过期时间）
///
/// 返回 SellResult，包含订单状态和成交信息
pub async fn execute_real_sell_with_expiry(
    token_id: &str,
    shares: f64,
    price: f64,
    expiry_minutes: Option<i64>,
) -> Result<String, String> {
    // 先检查 token 余额
    let (balance, redeemable) = query_token_balance(token_id).await?;

    // 如果可 redeem，不应该卖出，应该等待 redeem
    if redeemable {
        return Err(format!("仓位可 redeem，不需要卖出: 持有 {:.2}", balance));
    }

    // 如果余额为 0 或太少，跳过
    if balance < 1.0 {
        return Err(format!(
            "余额不足: 持有 {:.2}, 需要 {:.2} (订单可能未成交或已卖出)",
            balance, shares
        ));
    }

    // 如果余额比预期少很多（超过 20%），打印警告但继续卖出
    if balance < shares * 0.8 {
        println!(
            "⚠️ 实际余额 ({:.2}) 比预期 ({:.2}) 少 {:.1}%，可能部分成交",
            balance,
            shares,
            (1.0 - balance / shares) * 100.0
        );
    }

    // 同步 CLOB allowance（Conditional），用链上余额与 CLOB 可用余额的较小值
    let clob_allowance = clob_client::sync_conditional_balance(token_id).await?;

    if clob_allowance < 1e-6 {
        return Err(format!("CLOB 可用余额为 0，链上余额 {:.2}", balance));
    }

    let effective_shares = balance.min(clob_allowance).min(shares);

    if effective_shares < 1.0 {
        return Err(format!(
            "可卖数量不足: 链上 {:.2}, CLOB {:.2}, 计划 {:.2}",
            balance, clob_allowance, shares
        ));
    }

    // CLOB 要求 size 最多 2 位小数，必须向下截断（不能四舍五入）
    let truncated_shares = (effective_shares * 100.0).floor() / 100.0;
    let sell_shares = Decimal::from_str(&format!("{:.2}", truncated_shares))
        .map_err(|e| format!("数量格式错误: {}", e))?;

    // 价格截断到 4 位小数（支持所有 tick size: 0.01/0.001/0.0001）
    let truncated_price = (price * 10000.0).floor() / 10000.0;
    let sell_price = Decimal::from_str(&format!("{:.4}", truncated_price))
        .map_err(|e| format!("价格格式错误: {}", e))?;

    // 使用带过期时间的限价单
    let result = clob_client::submit_limit_order_with_expiry(
        token_id,
        Side::Sell,
        sell_price,
        sell_shares,
        expiry_minutes,
    )
    .await?;

    let expiry_str = expiry_minutes
        .map(|m| format!(" ({}分钟过期)", m))
        .unwrap_or_default();
    println!(
        "📤 卖单已提交: token={}, shares={:.2}, price={:.2}¢, order_id={}{}",
        token_id,
        effective_shares,
        price * 100.0,
        result.order_id,
        expiry_str
    );

    // 🔧 等待并查询订单状态，确认是否成交
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;

    let (order_status, matched_size, original_size, _order_price) =
        match clob_client::query_order(&result.order_id).await {
            Ok(r) => r,
            Err(e) => {
                println!("⚠️ 查询卖单状态失败: {}, 假定已提交", e);
                // 查询失败时返回订单 ID，让调用者决定
                return Ok(result.order_id);
            }
        };

    match order_status {
        OrderStatusType::Matched => {
            println!(
                "✅ 卖单成交确认: {:.2}/{:.2} @ {:.2}¢",
                matched_size,
                original_size,
                price * 100.0
            );
            Ok(result.order_id)
        }
        OrderStatusType::Live => {
            // 挂单中，部分成交或等待
            if matched_size > 0.0 {
                println!(
                    "📋 卖单部分成交: {:.2}/{:.2}, 剩余挂单中",
                    matched_size, original_size
                );
                Ok(result.order_id)
            } else {
                println!("📋 卖单挂单中，等待成交: order_id={}", result.order_id);
                Ok(result.order_id)
            }
        }
        OrderStatusType::Canceled => Err(format!("卖单已取消: order_id={}", result.order_id)),
        OrderStatusType::Unmatched => Err(format!(
            "卖单无对手盘: order_id={} (流动性不足)",
            result.order_id
        )),
        _ => {
            println!(
                "⚠️ 卖单状态异常: {:?}, order_id={}",
                order_status, result.order_id
            );
            Ok(result.order_id)
        }
    }
}

/// 查询订单状态
///
/// 返回 (状态, 已成交数量, 原始数量, 订单价格)
/// 状态类型：Live, Matched, Canceled, Delayed, Unmatched
pub async fn query_order_status(
    order_id: &str,
) -> Result<(OrderStatusType, f64, f64, f64), String> {
    clob_client::query_order(order_id).await
}

/// 查询订单状态（优先从 WebSocket 缓存读取）
///
/// 对于高频交易场景，优先从 WebSocket User Channel 缓存读取订单状态，
/// 如果缓存中没有或缓存过期，则回退到 REST API 查询。
///
/// 参数:
/// - state: AppState 引用，用于访问缓存
/// - order_id: 订单 ID
///
/// 返回 (状态, 已成交数量, 原始数量, 订单价格)
///
/// 缓存命中时 order_price 返回 0.0（缓存不存储价格），调用者应使用自己的价格
pub async fn query_order_status_cached(
    state: &std::sync::Arc<crate::arb_strategy::state::AppState>,
    order_id: &str,
) -> Result<(OrderStatusType, f64, f64, f64), String> {
    // 1. 优先从 WebSocket 缓存读取
    if let Some(cached) = state.order_status_cache.get(order_id) {
        let age_ms = chrono::Utc::now().timestamp_millis() - cached.updated_at;

        if age_ms < 10_000 {
            tracing::debug!(
                order_id,
                age_ms,
                status = ?cached.status,
                "📦 从 WS 缓存读取订单状态"
            );
            return Ok((
                cached.status.clone(),
                cached.size_matched,
                cached.original_size,
                0.0,
            ));
        }
    }

    // 2. 缓存未命中或已过期，回退到 REST API
    tracing::debug!(order_id, "📡 从 REST API 查询订单状态");
    clob_client::query_order(order_id).await
}

/// 轮询等待订单成交（可选功能）
///
/// 用于等待 Live 状态的订单最终成交或取消。
/// 注意：高频策略中通常不需要等待，直接用 `execute_real_trade` 的即时结果即可。
///
/// 参数:
/// - order_id: 订单 ID
/// - timeout_secs: 最大等待时间（秒）
/// - poll_interval_ms: 轮询间隔（毫秒）
///
/// 返回:
/// - Ok((true, matched, original)) - 订单已成交
/// - Ok((false, matched, original)) - 订单未成交（超时/取消/未匹配）
/// - Err(e) - 查询失败
#[allow(dead_code)]
pub async fn wait_for_order_fill(
    order_id: &str,
    timeout_secs: u64,
    poll_interval_ms: u64,
) -> Result<(bool, f64, f64), String> {
    use std::time::{Duration, Instant};

    let start = Instant::now();
    let timeout = Duration::from_secs(timeout_secs);
    let poll_interval = Duration::from_millis(poll_interval_ms);

    loop {
        // 检查超时
        if start.elapsed() > timeout {
            println!("⏱️ 订单 {} 等待超时 ({}s)", order_id, timeout_secs);
            return Ok((false, 0.0, 0.0));
        }

        // 查询订单状态
        match query_order_status(order_id).await {
            Ok((status, size_matched, original_size, _)) => {
                match status {
                    OrderStatusType::Matched => {
                        println!(
                            "✅ 订单 {} 已成交: {:.2}/{:.2}",
                            order_id, size_matched, original_size
                        );
                        return Ok((true, size_matched, original_size));
                    }
                    OrderStatusType::Canceled | OrderStatusType::Unmatched => {
                        println!("❌ 订单 {} 已取消/未匹配: {:?}", order_id, status);
                        return Ok((false, size_matched, original_size));
                    }
                    OrderStatusType::Live | OrderStatusType::Delayed => {
                        // 继续等待
                        tokio::time::sleep(poll_interval).await;
                    }
                    _ => {
                        println!("⚠️ 订单 {} 未知状态: {:?}", order_id, status);
                        tokio::time::sleep(poll_interval).await;
                    }
                }
            }
            Err(e) => {
                println!("⚠️ 查询订单 {} 失败: {}", order_id, e);
                tokio::time::sleep(poll_interval).await;
            }
        }
    }
}

/// 取消订单
///
/// 用于取消 Live 状态的挂单
#[allow(dead_code)]
pub async fn cancel_order(order_id: &str) -> Result<bool, String> {
    let cancelled = clob_client::cancel_order_by_id(order_id).await?;

    if cancelled {
        println!("✅ 订单 {} 已取消", order_id);
    } else {
        println!("⚠️ 订单 {} 取消失败", order_id);
    }

    Ok(cancelled)
}
