//! 工具函数

/// 获取当前 15 分钟窗口的时间戳（向下取整到最近的 15 分钟）
pub fn get_current_15min_window_timestamp() -> i64 {
    let now = chrono::Utc::now().timestamp();
    (now / 900) * 900 // 900 秒 = 15 分钟
}

/// 获取当前 5 分钟窗口的时间戳（向下取整到最近的 5 分钟）
pub fn get_current_5min_window_timestamp() -> i64 {
    let now = chrono::Utc::now().timestamp();
    (now / 300) * 300 // 300 秒 = 5 分钟
}

/// 计算距离下一个 15 分钟窗口的秒数
#[allow(dead_code)]
pub fn seconds_until_next_window() -> u64 {
    let now = chrono::Utc::now().timestamp();
    let window_seconds: i64 = 15 * 60;
    let next_window = ((now / window_seconds) + 1) * window_seconds;
    (next_window - now) as u64
}

/// 计算距离下一个 5 分钟窗口的秒数
#[allow(dead_code)]
pub fn seconds_until_next_5min_window() -> u64 {
    let now = chrono::Utc::now().timestamp();
    let window_seconds: i64 = 5 * 60;
    let next_window = ((now / window_seconds) + 1) * window_seconds;
    (next_window - now) as u64
}

/// 格式化时间戳为可读字符串
#[allow(dead_code)]
pub fn format_timestamp(timestamp: i64) -> String {
    chrono::DateTime::from_timestamp(timestamp, 0)
        .map(|dt| dt.format("%H:%M UTC").to_string())
        .unwrap_or_default()
}

/// 格式化价格（美分）
#[allow(dead_code)]
pub fn format_price_cents(price: f64) -> String {
    format!("{:.0}¢", price * 100.0)
}

/// 格式化美元金额
#[allow(dead_code)]
pub fn format_usd(amount: f64) -> String {
    format!("${:.2}", amount)
}
