//! 订单簿监控模块
//!
//! 优化点：
//! 1. 使用 backoff 实现指数退避重连
//! 2. 使用 tracing 替代 println
//! 3. 使用 try_write 避免锁竞争
//! 4. 后台预获取市场数据，实现无缝窗口切换
//! 5. 🔧 所有阻塞操作都有超时保护

use backoff::ExponentialBackoff;
use backoff::backoff::Backoff;
use futures::StreamExt;
use polymarket_client_sdk_v2::clob::ws::{BookUpdate, Client as WsClient};
use polymarket_client_sdk_v2::types::U256;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tracing::{debug, error, info, warn};

use crate::arb_strategy::clob_client;
use crate::arb_strategy::market::{fetch_5min_markets, fetch_markets};
use crate::arb_strategy::state::AppState;
use crate::arb_strategy::types::{MarketData, OrderLevel, OrderbookUpdate};

/// 计算距离下一个 15 分钟窗口的秒数
fn seconds_until_next_window() -> u64 {
    let now = chrono::Utc::now().timestamp();
    let window_seconds: i64 = 15 * 60;
    let next_window = ((now / window_seconds) + 1) * window_seconds;
    (next_window - now) as u64
}

/// 计算距离下一个 5 分钟窗口的秒数
fn seconds_until_next_5min_window() -> u64 {
    let now = chrono::Utc::now().timestamp();
    let next_window = ((now / 300) + 1) * 300;
    (next_window - now) as u64
}

/// 创建指数退避配置（更积极的重试）
fn create_backoff() -> ExponentialBackoff {
    ExponentialBackoff {
        initial_interval: Duration::from_millis(500),
        max_interval: Duration::from_secs(10), // 最多等 10 秒
        max_elapsed_time: None,                // 永不放弃
        multiplier: 1.5,
        ..ExponentialBackoff::default()
    }
}

/// 带超时的市场数据获取
async fn fetch_markets_with_timeout() -> HashMap<String, MarketData> {
    match tokio::time::timeout(Duration::from_secs(10), fetch_markets()).await {
        Ok(markets) => markets,
        Err(_) => {
            warn!("⚠️ 获取市场数据超时 (10秒)");
            HashMap::new()
        }
    }
}

/// 启动订单簿监控（带自动重连和无缝切换）
pub async fn start_orderbook_monitor(state: Arc<AppState>) {
    let mut backoff = create_backoff();
    let mut last_update = std::time::Instant::now();
    let mut next_markets: Option<HashMap<String, MarketData>> = None;
    let mut force_quick_reconnect = false; // 快速重连标志（跳过市场数据更新）
    let mut consecutive_failures = 0u32; // 连续失败计数

    loop {
        // 🔧 修复：每次循环开始都检查重连请求
        if state.ws_reconnect_requested.swap(false, Ordering::SeqCst) {
            info!("🔄 收到手动重连请求");
            force_quick_reconnect = true;
            consecutive_failures = 0; // 重置失败计数
        }

        // 如果连续失败过多，强制使用缓存重连
        if consecutive_failures > 3 {
            warn!(
                failures = consecutive_failures,
                "⚠️ 连续失败过多，强制使用缓存"
            );
            force_quick_reconnect = true;
        }

        // 使用预获取的市场数据，或者快速重连（使用缓存），或者重新获取
        let new_markets = if let Some(cached) = next_markets.take() {
            info!("🚀 使用预获取的市场数据");
            cached
        } else if force_quick_reconnect {
            // 快速重连：使用当前缓存的市场数据
            force_quick_reconnect = false;
            let cached = state.markets.read().await.clone();
            if !cached.is_empty() {
                info!("⚡ 快速重连：使用缓存的市场数据 ({} 个)", cached.len());
                cached
            } else {
                info!("🔄 缓存为空，获取市场数据...");
                // 即使是快速重连，也需要获取数据（但超时时间短）
                tokio::time::sleep(Duration::from_secs(1)).await;
                fetch_markets_with_timeout().await
            }
        } else {
            info!("🔄 获取市场数据...");
            // 等待让 Polymarket 网页数据更新，但检查中断请求
            for _ in 0..3 {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if state.ws_reconnect_requested.load(Ordering::SeqCst) {
                    info!("🔄 等待中收到重连请求，跳过...");
                    break;
                }
            }
            fetch_markets_with_timeout().await
        };

        // 从市场数据中提取 Polymarket 官方 PTB（上一窗口 closePrice）
        {
            let mut ptb = state.price_to_beat.write().await;
            for (token, market) in &new_markets {
                if let Some(price) = market.price_to_beat {
                    ptb.insert(token.clone(), price);
                }
            }
        }

        {
            let mut m = state.markets.write().await;
            *m = new_markets;
        }

        // 清空旧的 orderbook 数据
        {
            let mut orderbook = state.latest_orderbook.write().await;
            orderbook.clear();
        }

        // 通知前端清空 orderbook 缓存
        let _ = state.orderbook_tx.send(OrderbookUpdate {
            token: "__CLEAR__".to_owned(),
            side: String::new(),
            bids: vec![],
            asks: vec![],
            best_bid: None,
            best_ask: None,
            spread: None,
            timestamp: chrono::Utc::now().timestamp_millis(),
        });

        // 获取当前市场
        let markets: Vec<MarketData> = {
            let m = state.markets.read().await;
            m.values()
                .filter(|m| m.active && m.accepting_orders)
                .cloned()
                .collect()
        };

        if markets.is_empty() {
            // 检查是否有手动重连请求
            if state.ws_reconnect_requested.swap(false, Ordering::SeqCst) {
                info!("🔄 收到手动重连请求，重新获取市场数据...");
            } else {
                warn!("⏳ 无活跃市场，等待 3 秒...");
            }
            consecutive_failures += 1;
            // 分段等待，每秒检查一次中断请求
            for _ in 0..3 {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if state.ws_reconnect_requested.load(Ordering::SeqCst) {
                    break;
                }
            }
            continue;
        }

        info!(count = markets.len(), "✅ 找到活跃市场");

        // 收集所有 token IDs
        let mut token_ids: Vec<U256> = Vec::new();
        let mut token_map: HashMap<String, (String, String)> = HashMap::new();

        for market in &markets {
            if let Ok(id) = market.up_token_id.parse::<U256>() {
                token_ids.push(id);
            }
            if let Ok(id) = market.down_token_id.parse::<U256>() {
                token_ids.push(id);
            }
            token_map.insert(
                market.up_token_id.clone(),
                (market.token.clone(), "UP".to_owned()),
            );
            token_map.insert(
                market.down_token_id.clone(),
                (market.token.clone(), "DOWN".to_owned()),
            );
        }

        // 计算到下一个 15 分钟窗口的时间
        let secs_until_next = seconds_until_next_window();
        let monitor_duration = secs_until_next + 2;
        let prefetch_at = if secs_until_next > 5 {
            secs_until_next - 5
        } else {
            0
        };

        info!(
            tokens = token_ids.len(),
            switch_in_secs = monitor_duration,
            "📡 连接 WebSocket"
        );

        if let Some(proxy_url) = clob_client::runtime_proxy_enabled().await {
            error!(
                proxy = %proxy_url,
                "❌ v2 SDK WebSocket 不支持运行时代理，已阻止直连"
            );
            let wait = backoff.next_backoff().unwrap_or(Duration::from_secs(30));
            tokio::time::sleep(wait).await;
            continue;
        }

        // 连接 WebSocket
        // 注：SDK 内置心跳机制（默认 5 秒间隔，15 秒超时）
        let ws = WsClient::default();
        match ws.subscribe_orderbook(token_ids) {
            Ok(stream) => {
                // 连接成功，重置计数器
                backoff.reset();
                consecutive_failures = 0;
                info!("✅ WebSocket 已连接");

                let mut stream = Box::pin(stream);
                let start_time = tokio::time::Instant::now();
                let deadline = start_time + Duration::from_secs(monitor_duration);
                let prefetch_deadline = start_time + Duration::from_secs(prefetch_at);
                let mut update_count = 0u64;
                let mut timeout_count = 0u32;
                let mut prefetch_started = false;
                let mut prefetch_handle: Option<
                    tokio::task::JoinHandle<HashMap<String, MarketData>>,
                > = None;

                let mut manual_reconnect = false;

                // 🔧 修复：使用更短的超时（5秒），更频繁地检查中断请求
                while tokio::time::Instant::now() < deadline {
                    // 检查是否有手动重连请求
                    if state.ws_reconnect_requested.swap(false, Ordering::SeqCst) {
                        info!("🔄 收到手动重连请求，立即断开连接...");
                        manual_reconnect = true;
                        force_quick_reconnect = true;
                        break;
                    }

                    // 在窗口结束前 5 秒启动后台预获取
                    if !prefetch_started && tokio::time::Instant::now() >= prefetch_deadline {
                        prefetch_started = true;
                        debug!("🔮 预获取下一窗口市场数据...");
                        prefetch_handle = Some(tokio::spawn(async {
                            let secs = seconds_until_next_window();
                            if secs > 0 {
                                tokio::time::sleep(Duration::from_secs(secs)).await;
                            }

                            // 重试机制：最多尝试 3 次
                            for attempt in 1..=3 {
                                tokio::time::sleep(Duration::from_secs(10)).await;
                                debug!(attempt, "🔄 预获取市场数据...");

                                let markets = fetch_markets_with_timeout().await;
                                if !markets.is_empty() {
                                    debug!("✅ 预获取市场数据成功");
                                    return markets;
                                }
                                debug!("⏳ 市场数据未就绪，10秒后重试...");
                            }

                            fetch_markets_with_timeout().await
                        }));
                    }

                    // 🔧 修复：使用更短的超时（5秒），更快响应
                    let timeout = tokio::time::timeout(Duration::from_secs(5), stream.next()).await;

                    match timeout {
                        Ok(Some(Ok(book))) => {
                            timeout_count = 0;
                            update_count += 1;
                            last_update = std::time::Instant::now();

                            // 更新 WebSocket 最后更新时间戳
                            state
                                .ws_last_update
                                .store(chrono::Utc::now().timestamp_millis(), Ordering::SeqCst);

                            let asset_id_str = book.asset_id.to_string();
                            if let Some((token, side)) = token_map.get(&asset_id_str) {
                                let update = process_orderbook(&book, token, side);

                                // 使用 try_write 避免阻塞
                                if let Ok(mut latest) = state.latest_orderbook.try_write() {
                                    let token_books = latest.entry(token.clone()).or_default();
                                    token_books.insert(side.clone(), update.clone());
                                } else {
                                    let mut latest = state.latest_orderbook.write().await;
                                    let token_books = latest.entry(token.clone()).or_default();
                                    token_books.insert(side.clone(), update.clone());
                                }

                                let _ = state.orderbook_tx.send(update);

                                if update_count % 1000 == 0 {
                                    debug!(count = update_count, "📊 订单簿更新");
                                }
                            }
                        }
                        Ok(Some(Err(e))) => {
                            error!(error = %e, "❌ WebSocket 错误，快速重连");
                            force_quick_reconnect = true;
                            break;
                        }
                        Ok(None) => {
                            warn!("⚠️ WebSocket 流结束，快速重连");
                            force_quick_reconnect = true;
                            break;
                        }
                        Err(_) => {
                            timeout_count += 1;
                            let since_last = last_update.elapsed().as_secs();

                            // 🔧 修复：每次超时都检查重连请求
                            if state.ws_reconnect_requested.swap(false, Ordering::SeqCst) {
                                info!("🔄 收到手动重连请求，立即断开连接...");
                                manual_reconnect = true;
                                force_quick_reconnect = true;
                                break;
                            }

                            // 🔧 修复：降低阈值到 30 秒，更快响应
                            if since_last > 30 {
                                warn!(secs = since_last, "⚠️ 长时间无数据，快速重连...");
                                force_quick_reconnect = true;
                                break;
                            }

                            // 每 6 次超时（约 30 秒）打印一次日志
                            if timeout_count >= 6 {
                                debug!(secs = since_last, "⏱️ 等待数据中...");
                                timeout_count = 0;
                            }
                        }
                    }
                }

                // 获取预获取的结果（手动重连时跳过等待）
                if let Some(handle) = prefetch_handle {
                    if manual_reconnect || force_quick_reconnect {
                        // 手动重连或快速重连时取消预获取任务，不等待
                        handle.abort();
                        info!("🔄 重连中，跳过预获取等待");
                    } else {
                        // 🔧 修复：预获取也加超时保护
                        match tokio::time::timeout(Duration::from_secs(30), handle).await {
                            Ok(Ok(markets)) => {
                                next_markets = Some(markets);
                                info!("✅ 预获取完成，无缝切换");
                            }
                            Ok(Err(e)) => {
                                warn!(error = %e, "⚠️ 预获取失败，将重新获取");
                            }
                            Err(_) => {
                                warn!("⚠️ 预获取超时，将重新获取");
                            }
                        }
                    }
                }

                if manual_reconnect {
                    info!("🔄 执行手动重连...");
                } else if !force_quick_reconnect {
                    info!(updates = update_count, "🔄 窗口切换");
                }
            }
            Err(e) => {
                consecutive_failures += 1;
                // 使用 backoff 计算下次重试延迟，但最多等 3 秒
                let wait_duration = backoff
                    .next_backoff()
                    .unwrap_or(Duration::from_secs(3))
                    .min(Duration::from_secs(3));
                error!(
                    error = %e,
                    wait_secs = wait_duration.as_millis() as f64 / 1000.0,
                    failures = consecutive_failures,
                    "❌ WebSocket 连接失败"
                );

                // 🔧 修复：分段等待，每 500ms 检查一次中断请求
                let wait_ms = wait_duration.as_millis() as u64;
                let intervals = wait_ms / 500;
                for _ in 0..intervals.max(1) {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    if state.ws_reconnect_requested.load(Ordering::SeqCst) {
                        info!("🔄 等待中收到重连请求");
                        break;
                    }
                }

                // 连接失败后使用快速重连（不重新获取市场数据）
                force_quick_reconnect = true;
            }
        }
    }
}

/// 处理订单簿数据
fn process_orderbook(book: &BookUpdate, token: &str, side: &str) -> OrderbookUpdate {
    let mut bids: Vec<OrderLevel> = book
        .bids
        .iter()
        .map(|o| OrderLevel {
            price: o.price.to_string().parse().unwrap_or(0.0),
            size: o.size.to_string().parse().unwrap_or(0.0),
        })
        .collect();
    let mut asks: Vec<OrderLevel> = book
        .asks
        .iter()
        .map(|o| OrderLevel {
            price: o.price.to_string().parse().unwrap_or(0.0),
            size: o.size.to_string().parse().unwrap_or(0.0),
        })
        .collect();

    bids.sort_by(|a, b| {
        b.price
            .partial_cmp(&a.price)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    asks.sort_by(|a, b| {
        a.price
            .partial_cmp(&b.price)
            .unwrap_or(std::cmp::Ordering::Equal)
    });

    bids.truncate(10);
    asks.truncate(10);

    let best_bid = bids.first().map(|o| o.price);
    let best_ask = asks.first().map(|o| o.price);
    let spread = match (best_bid, best_ask) {
        (Some(b), Some(a)) => Some(a - b),
        _ => None,
    };

    OrderbookUpdate {
        token: token.to_owned(),
        side: side.to_owned(),
        bids,
        asks,
        best_bid,
        best_ask,
        spread,
        timestamp: chrono::Utc::now().timestamp_millis(),
    }
}

/// 启动 5 分钟订单簿监控（简化版，无预获取）
pub async fn start_5min_orderbook_monitor(state: Arc<AppState>) {
    let mut backoff = create_backoff();
    let mut last_update = std::time::Instant::now();
    let mut force_quick_reconnect = false;
    let mut consecutive_failures = 0u32;

    loop {
        if state.ws_reconnect_requested.swap(false, Ordering::SeqCst) {
            info!("🔄 [5m] 收到手动重连请求");
            force_quick_reconnect = true;
            consecutive_failures = 0;
        }

        if consecutive_failures > 3 {
            warn!(
                failures = consecutive_failures,
                "⚠️ [5m] 连续失败过多，强制使用缓存"
            );
            force_quick_reconnect = true;
        }

        let new_markets = if force_quick_reconnect {
            force_quick_reconnect = false;
            let cached = state.markets_5m.read().await.clone();
            if !cached.is_empty() {
                info!("⚡ [5m] 快速重连：使用缓存的市场数据 ({} 个)", cached.len());
                cached
            } else {
                info!("🔄 [5m] 缓存为空，获取市场数据...");
                tokio::time::sleep(Duration::from_secs(1)).await;
                match tokio::time::timeout(Duration::from_secs(10), fetch_5min_markets()).await {
                    Ok(markets) => markets,
                    Err(_) => {
                        warn!("⚠️ [5m] 获取市场数据超时 (10秒)");
                        HashMap::new()
                    }
                }
            }
        } else {
            info!("🔄 [5m] 获取市场数据...");
            for _ in 0..3 {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if state.ws_reconnect_requested.load(Ordering::SeqCst) {
                    info!("🔄 [5m] 等待中收到重连请求，跳过...");
                    break;
                }
            }
            match tokio::time::timeout(Duration::from_secs(10), fetch_5min_markets()).await {
                Ok(markets) => markets,
                Err(_) => {
                    warn!("⚠️ [5m] 获取市场数据超时 (10秒)");
                    HashMap::new()
                }
            }
        };

        {
            let mut ptb = state.price_to_beat_5m.write().await;
            for (token, market) in &new_markets {
                if let Some(price) = market.price_to_beat {
                    ptb.insert(token.clone(), price);
                }
            }
        }

        {
            let mut m = state.markets_5m.write().await;
            *m = new_markets;
        }

        {
            let mut orderbook = state.latest_orderbook_5m.write().await;
            orderbook.clear();
        }

        let _ = state.orderbook_5m_tx.send(OrderbookUpdate {
            token: "__CLEAR__".to_owned(),
            side: String::new(),
            bids: vec![],
            asks: vec![],
            best_bid: None,
            best_ask: None,
            spread: None,
            timestamp: chrono::Utc::now().timestamp_millis(),
        });

        let markets: Vec<MarketData> = {
            let m = state.markets_5m.read().await;
            m.values()
                .filter(|m| m.active && m.accepting_orders)
                .cloned()
                .collect()
        };

        if markets.is_empty() {
            if state.ws_reconnect_requested.swap(false, Ordering::SeqCst) {
                info!("🔄 [5m] 收到手动重连请求，重新获取市场数据...");
            } else {
                warn!("⏳ [5m] 无活跃市场，等待 3 秒...");
            }
            consecutive_failures += 1;
            for _ in 0..3 {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if state.ws_reconnect_requested.load(Ordering::SeqCst) {
                    break;
                }
            }
            continue;
        }

        info!(count = markets.len(), "✅ [5m] 找到活跃市场");

        let mut token_ids: Vec<U256> = Vec::new();
        let mut token_map: HashMap<String, (String, String)> = HashMap::new();

        for market in &markets {
            if let Ok(id) = market.up_token_id.parse::<U256>() {
                token_ids.push(id);
            }
            if let Ok(id) = market.down_token_id.parse::<U256>() {
                token_ids.push(id);
            }
            token_map.insert(
                market.up_token_id.clone(),
                (market.token.clone(), "UP".to_owned()),
            );
            token_map.insert(
                market.down_token_id.clone(),
                (market.token.clone(), "DOWN".to_owned()),
            );
        }

        let secs_until_next = seconds_until_next_5min_window();
        let monitor_duration = secs_until_next + 2;

        info!(
            tokens = token_ids.len(),
            switch_in_secs = monitor_duration,
            "📡 [5m] 连接 WebSocket"
        );

        if let Some(proxy_url) = clob_client::runtime_proxy_enabled().await {
            error!(
                proxy = %proxy_url,
                "❌ [5m] v2 SDK WebSocket 不支持运行时代理，已阻止直连"
            );
            let wait = backoff.next_backoff().unwrap_or(Duration::from_secs(30));
            tokio::time::sleep(wait).await;
            continue;
        }

        let ws = WsClient::default();
        match ws.subscribe_orderbook(token_ids) {
            Ok(stream) => {
                backoff.reset();
                consecutive_failures = 0;
                info!("✅ [5m] WebSocket 已连接");

                let mut stream = Box::pin(stream);
                let start_time = tokio::time::Instant::now();
                let deadline = start_time + Duration::from_secs(monitor_duration);
                let mut update_count = 0u64;
                let mut timeout_count = 0u32;
                let mut manual_reconnect = false;

                while tokio::time::Instant::now() < deadline {
                    if state.ws_reconnect_requested.swap(false, Ordering::SeqCst) {
                        info!("🔄 [5m] 收到手动重连请求，立即断开连接...");
                        manual_reconnect = true;
                        force_quick_reconnect = true;
                        break;
                    }

                    let timeout = tokio::time::timeout(Duration::from_secs(5), stream.next()).await;

                    match timeout {
                        Ok(Some(Ok(book))) => {
                            timeout_count = 0;
                            update_count += 1;
                            last_update = std::time::Instant::now();

                            state
                                .ws_last_update
                                .store(chrono::Utc::now().timestamp_millis(), Ordering::SeqCst);

                            let asset_id_str = book.asset_id.to_string();
                            if let Some((token, side)) = token_map.get(&asset_id_str) {
                                let update = process_orderbook(&book, token, side);

                                if let Ok(mut latest) = state.latest_orderbook_5m.try_write() {
                                    let token_books = latest.entry(token.clone()).or_default();
                                    token_books.insert(side.clone(), update.clone());
                                } else {
                                    let mut latest = state.latest_orderbook_5m.write().await;
                                    let token_books = latest.entry(token.clone()).or_default();
                                    token_books.insert(side.clone(), update.clone());
                                }

                                let _ = state.orderbook_5m_tx.send(update);

                                if update_count % 1000 == 0 {
                                    debug!(count = update_count, "📊 [5m] 订单簿更新");
                                }
                            }
                        }
                        Ok(Some(Err(e))) => {
                            error!(error = %e, "❌ [5m] WebSocket 错误，快速重连");
                            force_quick_reconnect = true;
                            break;
                        }
                        Ok(None) => {
                            warn!("⚠️ [5m] WebSocket 流结束，快速重连");
                            force_quick_reconnect = true;
                            break;
                        }
                        Err(_) => {
                            timeout_count += 1;
                            let since_last = last_update.elapsed().as_secs();

                            if state.ws_reconnect_requested.swap(false, Ordering::SeqCst) {
                                info!("🔄 [5m] 收到手动重连请求，立即断开连接...");
                                manual_reconnect = true;
                                force_quick_reconnect = true;
                                break;
                            }

                            if since_last > 30 {
                                warn!(secs = since_last, "⚠️ [5m] 长时间无数据，快速重连...");
                                force_quick_reconnect = true;
                                break;
                            }

                            if timeout_count >= 6 {
                                debug!(secs = since_last, "⏱️ [5m] 等待数据中...");
                                timeout_count = 0;
                            }
                        }
                    }
                }

                if manual_reconnect {
                    info!("🔄 [5m] 执行手动重连...");
                } else if !force_quick_reconnect {
                    info!(updates = update_count, "🔄 [5m] 窗口切换");
                }
            }
            Err(e) => {
                consecutive_failures += 1;
                let wait_duration = backoff
                    .next_backoff()
                    .unwrap_or(Duration::from_secs(3))
                    .min(Duration::from_secs(3));
                error!(
                    error = %e,
                    wait_secs = wait_duration.as_millis() as f64 / 1000.0,
                    failures = consecutive_failures,
                    "❌ [5m] WebSocket 连接失败"
                );

                let wait_ms = wait_duration.as_millis() as u64;
                let intervals = wait_ms / 500;
                for _ in 0..intervals.max(1) {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    if state.ws_reconnect_requested.load(Ordering::SeqCst) {
                        info!("🔄 [5m] 等待中收到重连请求");
                        break;
                    }
                }

                force_quick_reconnect = true;
            }
        }
    }
}
