//! Chainlink 价格监控模块

use backoff::ExponentialBackoff;
use backoff::backoff::Backoff;
use futures::StreamExt;
use polymarket_client_sdk_v2::rtds::Client as RtdsClient;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, error, info, warn};

use crate::arb_strategy::state::AppState;
use crate::arb_strategy::types::PriceUpdate;
use crate::arb_strategy::utils::{
    get_current_5min_window_timestamp, get_current_15min_window_timestamp,
};

/// 创建指数退避配置
fn create_backoff() -> ExponentialBackoff {
    ExponentialBackoff {
        initial_interval: Duration::from_secs(2),
        max_interval: Duration::from_secs(30),
        max_elapsed_time: None,
        multiplier: 2.0,
        ..ExponentialBackoff::default()
    }
}

/// 启动 Chainlink 价格监控
pub async fn start_price_monitor(state: Arc<AppState>) {
    info!("💰 启动 Chainlink 价格监控...");

    let mut backoff = create_backoff();

    // 存储每个 token 的最新价格
    let mut last_prices: HashMap<String, f64> = HashMap::new();
    // 存储每个 token 在当前窗口收到的第一个价格及其时间戳
    let mut first_price_in_window: HashMap<String, (f64, i64)> = HashMap::new();
    // 记录当前追踪的窗口时间戳
    let mut tracked_window = get_current_15min_window_timestamp();
    // 是否已初始化
    let mut initialized = false;
    // 是否已记录当前窗口的 PTB
    let mut ptb_recorded_for_window: i64 = 0;

    // ===== 5 分钟 PTB 追踪 =====
    let mut tracked_window_5m = get_current_5min_window_timestamp();
    let mut first_price_in_window_5m: HashMap<String, (f64, i64)> = HashMap::new();

    loop {
        if let Some(proxy_url) = crate::arb_strategy::clob_client::runtime_proxy_enabled().await {
            error!(
                proxy = %proxy_url,
                "❌ v2 SDK RTDS WebSocket 不支持运行时代理，已阻止直连"
            );
            let wait = backoff.next_backoff().unwrap_or(Duration::from_secs(30));
            tokio::time::sleep(wait).await;
            continue;
        }

        let rtds = RtdsClient::default();

        match rtds.subscribe_chainlink_prices(None) {
            Ok(stream) => {
                // 连接成功，重置 backoff
                backoff.reset();
                info!("✅ Chainlink 价格流已连接");
                let mut stream = Box::pin(stream);

                while let Some(result) = stream.next().await {
                    match result {
                        Ok(price_data) => {
                            let token = match price_data.symbol.to_lowercase().as_str() {
                                "btc/usd" => "BTC",
                                "eth/usd" => "ETH",
                                "sol/usd" => "SOL",
                                "xrp/usd" => "XRP",
                                _ => continue,
                            };

                            let price: f64 = match price_data.value.to_string().parse::<f64>() {
                                Ok(p) if p > 0.0 => p,
                                _ => continue, // Skip invalid/zero prices
                            };
                            let chainlink_ts_ms = price_data.timestamp as i64;
                            let chainlink_ts_sec = chainlink_ts_ms / 1000;

                            // 计算这个价格数据属于哪个 15 分钟窗口
                            let price_window = (chainlink_ts_sec / 900) * 900;
                            let current_window = get_current_15min_window_timestamp();

                            // ===== 5 分钟 PTB 追踪 =====
                            let current_window_5m = get_current_5min_window_timestamp();
                            let price_window_5m = (chainlink_ts_sec / 300) * 300;

                            if current_window_5m != tracked_window_5m {
                                first_price_in_window_5m.clear();
                                {
                                    let mut ptb = state.price_to_beat_5m.write().await;
                                    ptb.clear();
                                }

                                {
                                    let mut w = state.current_window_5m.write().await;
                                    *w = current_window_5m;
                                }
                                tracked_window_5m = current_window_5m;
                            }

                            if price_window_5m == current_window_5m
                                && !first_price_in_window_5m.contains_key(token)
                            {
                                first_price_in_window_5m
                                    .insert(token.to_owned(), (price, chainlink_ts_ms));
                            }

                            // 5min 窗口更短，每收到一个 token 的首个价格就立即设置 PTB（无需等齐 4 个）
                            if price_window_5m == current_window_5m {
                                let mut ptb = state.price_to_beat_5m.write().await;
                                if !ptb.contains_key(token) {
                                    ptb.insert(token.to_owned(), price);
                                    let offset_ms =
                                        chainlink_ts_ms - current_window_5m as i64 * 1000;
                                    info!(token, price = %format!("${:.2}", price), offset_ms, "[5m] PTB 已设置");
                                }
                                if ptb.len() >= 4 {
                                    let _ = current_window_5m; // all tokens recorded
                                }
                            }
                            // ===== 5 分钟 PTB 追踪结束 =====

                            // 如果进入了新窗口
                            if current_window != tracked_window {
                                let window_time =
                                    chrono::DateTime::from_timestamp(current_window, 0)
                                        .map(|dt| dt.format("%H:%M UTC").to_string())
                                        .unwrap_or_default();
                                info!(window = %window_time, "🔔 新窗口开始");

                                // 清空上一窗口的 Chainlink 价格记录
                                first_price_in_window.clear();

                                // 窗口切换时重置 PTB
                                {
                                    let mut ptb = state.price_to_beat.write().await;
                                    ptb.clear();
                                }
                                ptb_recorded_for_window = 0;

                                {
                                    let mut window = state.current_window.write().await;
                                    *window = current_window;
                                }

                                tracked_window = current_window;
                            }

                            // 如果这个价格数据的时间戳属于当前窗口，记录为"窗口内第一个价格"
                            if price_window == current_window {
                                if !first_price_in_window.contains_key(token) {
                                    first_price_in_window
                                        .insert(token.to_owned(), (price, chainlink_ts_ms));

                                    let offset_ms = chainlink_ts_ms - (current_window * 1000);
                                    info!(
                                        token = token,
                                        price = format!("${:.2}", price),
                                        offset_ms = offset_ms,
                                        "🎯 窗口首个 Chainlink 价格"
                                    );
                                }
                            }

                            // 当所有 4 个 token 都收到了当前窗口的第一个价格时
                            if first_price_in_window.len() >= 4
                                && ptb_recorded_for_window != current_window
                            {
                                ptb_recorded_for_window = current_window;

                                let mut ptb = state.price_to_beat.write().await;
                                for (t, (p, ts)) in &first_price_in_window {
                                    if !ptb.contains_key(t) {
                                        let offset_ms = ts - (current_window * 1000);
                                        ptb.insert(t.clone(), *p);
                                        debug!(
                                            token = t.as_str(),
                                            price = format!("${:.2}", p),
                                            offset_ms = offset_ms,
                                            "📌 PTB (Chainlink 备用)"
                                        );
                                    }
                                }
                            }

                            // 首次启动初始化
                            if !initialized && last_prices.len() >= 4 {
                                initialized = true;
                                let ptb = state.price_to_beat.read().await;
                                if ptb.is_empty() {
                                    drop(ptb);
                                    let mut ptb = state.price_to_beat.write().await;
                                    for (t, p) in &last_prices {
                                        ptb.insert(t.clone(), *p);
                                        debug!(
                                            token = t.as_str(),
                                            price = format!("${:.2}", p),
                                            "📌 初始 PTB (近似值)"
                                        );
                                    }
                                }
                            }

                            // 更新最新价格
                            last_prices.insert(token.to_owned(), price);
                            {
                                let mut current = state.current_prices.write().await;
                                current.insert(token.to_owned(), price);
                            }

                            // 推到价格历史 buffer（动态仓位用）
                            {
                                let mut ph = state.price_history.write().await;
                                ph.entry(token.to_owned())
                                    .or_default()
                                    .push(price, chainlink_ts_ms);
                            }

                            // 获取 15min 和 5min PTB
                            let ptb_value = {
                                let ptb = state.price_to_beat.read().await;
                                ptb.get(token).copied()
                            };
                            let ptb_5m_value = {
                                let ptb = state.price_to_beat_5m.read().await;
                                ptb.get(token).copied()
                            };

                            let update = PriceUpdate {
                                token: token.to_owned(),
                                price,
                                timestamp: price_data.timestamp as i64,
                                price_to_beat: ptb_value,
                                price_to_beat_5m: ptb_5m_value,
                            };

                            let _ = state.price_tx.send(update);
                        }
                        Err(e) => {
                            error!(error = %e, "❌ Chainlink 价格错误");
                            break;
                        }
                    }
                }
            }
            Err(e) => {
                error!(error = %e, "❌ Chainlink 连接失败");
            }
        }

        // 使用 backoff 计算重试延迟
        let wait_duration = backoff.next_backoff().unwrap_or(Duration::from_secs(30));
        warn!(
            wait_secs = wait_duration.as_secs(),
            "🔄 Chainlink 价格流重连中..."
        );
        tokio::time::sleep(wait_duration).await;
    }
}
