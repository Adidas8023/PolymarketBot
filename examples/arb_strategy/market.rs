//! 市场数据获取

use crate::arb_strategy::clob_client;
use crate::arb_strategy::types::MarketData;
use crate::arb_strategy::utils::{
    get_current_5min_window_timestamp, get_current_15min_window_timestamp,
};
use std::collections::HashMap;

/// 获取 15 分钟市场数据
pub async fn fetch_markets() -> HashMap<String, MarketData> {
    fetch_markets_with_interval(15).await
}

/// 获取 5 分钟市场数据
pub async fn fetch_5min_markets() -> HashMap<String, MarketData> {
    fetch_markets_with_interval(5).await
}

/// 通用市场数据获取（支持 5/15 分钟）
async fn fetch_markets_with_interval(interval_minutes: i64) -> HashMap<String, MarketData> {
    let timestamp = if interval_minutes == 5 {
        get_current_5min_window_timestamp()
    } else {
        get_current_15min_window_timestamp()
    };
    let interval_secs = interval_minutes * 60;
    let slug_suffix = format!("{}m", interval_minutes);

    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(8))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());

    let tokens: Vec<(&str, String, &str)> = ["BTC", "ETH", "SOL", "XRP"]
        .iter()
        .map(|&t| {
            let prefix = format!("{}-updown-{}", t.to_lowercase(), slug_suffix);
            (
                t,
                prefix,
                match t {
                    "BTC" => "BTCUSDT",
                    "ETH" => "ETHUSDT",
                    "SOL" => "SOLUSDT",
                    _ => "XRPUSDT",
                },
            )
        })
        .collect();

    let window_start = chrono::DateTime::from_timestamp(timestamp, 0)
        .map(|dt| dt.format("%H:%M").to_string())
        .unwrap_or_default();
    let window_end = chrono::DateTime::from_timestamp(timestamp + interval_secs, 0)
        .map(|dt| dt.format("%H:%M UTC").to_string())
        .unwrap_or_default();

    let mut markets = HashMap::new();

    for (token, slug_prefix, _binance_symbol) in &tokens {
        let slug = format!("{}-{}", slug_prefix, timestamp);
        let url = format!(
            "https://gamma-api.polymarket.com/events/slug/{}?tid={}",
            slug,
            chrono::Utc::now().timestamp_millis()
        );

        if let Ok(response) = client.get(&url).send().await {
            if response.status().is_success() {
                if let Ok(data) = response.json::<serde_json::Value>().await {
                    let title = data["title"].as_str().unwrap_or("未知").to_owned();
                    let active = data["active"].as_bool().unwrap_or(false);
                    let closed = data["closed"].as_bool().unwrap_or(true);

                    if let Some(market) = data["markets"].as_array().and_then(|m| m.first()) {
                        let accepting_orders = market["acceptingOrders"].as_bool().unwrap_or(false);
                        let clob_token_ids = market["clobTokenIds"].as_str().unwrap_or("");
                        let outcomes = market["outcomes"].as_str().unwrap_or("");

                        // 获取 eventStartTime（窗口开始的精确时间）
                        let event_start_timestamp = market["eventStartTime"]
                            .as_str()
                            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                            .map(|dt| dt.timestamp_millis());

                        if let Ok(ids) = serde_json::from_str::<Vec<String>>(clob_token_ids) {
                            if ids.len() >= 2 {
                                let outcome_list: Vec<String> =
                                    serde_json::from_str(outcomes).unwrap_or_default();
                                let (up_id, down_id) = if outcome_list
                                    .first()
                                    .map(|s| s.to_lowercase().contains("up"))
                                    .unwrap_or(false)
                                {
                                    (ids[0].clone(), ids[1].clone())
                                } else {
                                    (ids[1].clone(), ids[0].clone())
                                };

                                // 注意：PTB 由 Chainlink 价格监控模块按"每窗口首价"统一维护
                                // 不再从 Polymarket 网页获取 PTB，避免延迟/混乱

                                markets.insert(
                                    (*token).to_owned(),
                                    MarketData {
                                        token: (*token).to_owned(),
                                        title,
                                        slug,
                                        up_token_id: up_id,
                                        down_token_id: down_id,
                                        active: active && !closed,
                                        accepting_orders,
                                        window_start: window_start.clone(),
                                        window_end: window_end.clone(),
                                        event_start_timestamp,
                                        price_to_beat: None, // PTB 由 Chainlink 提供，这里不再获取
                                    },
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    markets
}

/// 从 Binance API 获取指定时间点的价格（使用 1 分钟 K 线）
///
/// 作为 Polymarket 获取失败时的备选方案
#[allow(dead_code)]
pub async fn fetch_price_at_timestamp(symbol: &str, timestamp_ms: i64) -> Option<f64> {
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .build()
        .ok()?;

    // 获取包含该时间点的 K 线数据（1分钟K线）
    // 扩大范围确保能找到精确匹配
    let url = format!(
        "https://api.binance.com/api/v3/klines?symbol={}&interval=1m&startTime={}&endTime={}&limit=5",
        symbol,
        timestamp_ms - 120000, // 前2分钟
        timestamp_ms + 60000   // 后1分钟
    );

    let response = client.get(&url).send().await.ok()?;
    let data: Vec<Vec<serde_json::Value>> = response.json().await.ok()?;

    // K 线格式: [open_time, open, high, low, close, volume, close_time, ...]
    // 找到包含目标时间的 K 线
    for kline in &data {
        if kline.len() < 7 {
            continue;
        }
        let open_time = kline[0].as_i64()?;
        let close_time = kline[6].as_i64()?;

        // 如果目标时间在这个 K 线区间内
        if timestamp_ms >= open_time && timestamp_ms <= close_time {
            let open_price: f64 = kline[1].as_str()?.parse().ok()?;
            let close_price: f64 = kline[4].as_str()?.parse().ok()?;

            // 计算目标时间在K线区间内的位置（0=开盘，1=收盘）
            let progress = (timestamp_ms - open_time) as f64 / (close_time - open_time) as f64;

            // 使用线性插值（更精确）
            let interpolated = open_price + (close_price - open_price) * progress;

            // 调试信息
            let target_time = chrono::DateTime::from_timestamp_millis(timestamp_ms)
                .map(|dt| dt.format("%H:%M:%S").to_string())
                .unwrap_or_default();
            println!(
                "  📊 {} Binance K线: open={:.2}, close={:.2}, target_time={}, progress={:.1}%, interpolated={:.2}",
                symbol,
                open_price,
                close_price,
                target_time,
                progress * 100.0,
                interpolated
            );

            return Some(interpolated);
        }
    }

    // 如果没找到精确匹配，使用最接近的 K 线
    if let Some(kline) = data.first() {
        if kline.len() >= 5 {
            let open_price: f64 = kline[1].as_str()?.parse().ok()?;
            println!(
                "  ⚠️ {} 未找到精确匹配K线，使用开盘价: {:.2}",
                symbol, open_price
            );
            return Some(open_price);
        }
    }

    None
}

/// 查询链上 CTF (Conditional Token) 真实余额
///
/// CTF 合约是 ERC1155，token_id 是持仓的 asset 字段（大整数字符串）
/// 返回余额（已转换为正常单位）
pub async fn query_ctf_balance_onchain(
    wallet_address: &str,
    token_id: &str,
) -> Result<f64, String> {
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .map_err(|e| format!("创建客户端失败: {}", e))?;

    // CTF 合约地址 (Polygon mainnet)
    let ctf_contract = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045";

    // ERC1155 balanceOf(address,uint256) selector = 0x00fdd58e
    // 参数: address (32 bytes, 左填充 0) + uint256 token_id (32 bytes)
    let address_clean = wallet_address.trim_start_matches("0x").to_lowercase();
    let address_padded = format!("{:0>64}", address_clean);

    // token_id 转为 hex（它是十进制大整数字符串，可能超过 u128）
    // 使用手动大整数转 hex
    let token_id_hex =
        decimal_to_hex_256bit(token_id).map_err(|e| format!("token_id 转换失败: {}", e))?;

    let call_data = format!("0x00fdd58e{}{}", address_padded, token_id_hex);

    let rpc_url =
        std::env::var("POLYGON_RPC_URL").unwrap_or_else(|_| "https://polygon-rpc.com".to_owned());

    let request_body = serde_json::json!({
        "jsonrpc": "2.0",
        "method": "eth_call",
        "params": [{
            "to": ctf_contract,
            "data": call_data
        }, "latest"],
        "id": 1
    });

    match client.post(&rpc_url).json(&request_body).send().await {
        Ok(resp) => {
            if resp.status().is_success() {
                if let Ok(data) = resp.json::<serde_json::Value>().await {
                    if let Some(result) = data.get("result").and_then(|r| r.as_str()) {
                        let balance_hex = result.trim_start_matches("0x");
                        if let Ok(balance_raw) = u128::from_str_radix(balance_hex, 16) {
                            // CTF token 是 6 decimals (与 USDC 相同)
                            let balance = balance_raw as f64 / 1_000_000.0;
                            return Ok(balance);
                        }
                    }
                    if let Some(error) = data.get("error") {
                        return Err(format!("RPC 错误: {:?}", error));
                    }
                }
                Err("无法解析 CTF 余额".to_owned())
            } else {
                Err(format!("RPC 错误: {}", resp.status()))
            }
        }
        Err(e) => Err(format!("请求失败: {}", e)),
    }
}

/// 将十进制大整数字符串转换为 64 字符的 hex（256 位）
fn decimal_to_hex_256bit(decimal_str: &str) -> Result<String, String> {
    // 手动实现大整数转 hex，支持任意大小
    let mut bytes = [0u8; 32]; // 256 bits = 32 bytes
    let mut num: Vec<u8> = decimal_str.bytes().map(|b| b.wrapping_sub(b'0')).collect();

    // 验证输入
    if num.iter().any(|&b| b > 9) {
        return Err("无效的十进制数字".to_owned());
    }

    // 转换为 bytes（从十进制到二进制）
    let mut byte_idx = 31i32;
    while !num.is_empty() && num.iter().any(|&x| x != 0) {
        if byte_idx < 0 {
            return Err("数字太大，超过 256 位".to_owned());
        }

        // 除以 256，得到余数
        let mut remainder = 0u16;
        for digit in num.iter_mut() {
            let current = remainder * 10 + (*digit as u16);
            *digit = (current / 256) as u8;
            remainder = current % 256;
        }
        bytes[byte_idx as usize] = remainder as u8;
        byte_idx -= 1;

        // 移除前导零
        while !num.is_empty() && num[0] == 0 {
            num.remove(0);
        }
    }

    // 转为 hex 字符串
    Ok(bytes.iter().map(|b| format!("{:02x}", b)).collect())
}

/// 查询 v2 collateral 余额（pUSD，UI 字段名仍沿用 usdc_balance）
pub async fn query_usdc_balance(address: &str) -> Result<f64, String> {
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .map_err(|e| format!("创建客户端失败: {}", e))?;

    let usdc_contract = format!("{:?}", clob_client::configured_collateral_address()?);

    // 构建 balanceOf 调用数据
    let address_clean = address.trim_start_matches("0x");
    let call_data = format!("0x70a08231000000000000000000000000{}", address_clean);

    let rpc_url =
        std::env::var("POLYGON_RPC_URL").unwrap_or_else(|_| "https://polygon-rpc.com".to_owned());

    let request_body = serde_json::json!({
        "jsonrpc": "2.0",
        "method": "eth_call",
        "params": [{
            "to": usdc_contract,
            "data": call_data
        }, "latest"],
        "id": 1
    });

    match client.post(&rpc_url).json(&request_body).send().await {
        Ok(resp) => {
            if resp.status().is_success() {
                if let Ok(data) = resp.json::<serde_json::Value>().await {
                    if let Some(result) = data.get("result").and_then(|r| r.as_str()) {
                        let balance_hex = result.trim_start_matches("0x");
                        if let Ok(balance_raw) = u128::from_str_radix(balance_hex, 16) {
                            let balance = balance_raw as f64 / 1_000_000.0; // USDC 6 decimals
                            return Ok(balance);
                        }
                    }
                    if let Some(error) = data.get("error") {
                        return Err(format!("RPC 错误: {:?}", error));
                    }
                }
                Err("无法解析余额".to_owned())
            } else {
                Err(format!("RPC 错误: {}", resp.status()))
            }
        }
        Err(e) => Err(format!("请求失败: {}", e)),
    }
}
