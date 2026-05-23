//! 策略配置管理和持久化

use crate::arb_strategy::types::{OrderType, StrategyStats, TrendTradeRecord};
use serde::{Deserialize, Serialize};
use std::path::Path;

/// 默认 redeem 检查间隔
fn default_redeem_interval() -> u32 {
    2
}

/// 默认止损确认次数
fn default_stop_loss_confirm_count() -> u32 {
    3
}

/// 默认买入确认次数（连续 N 次检查均满足条件才下单，防假突破）
fn default_buy_confirm_count() -> u32 {
    3
}

/// 默认动态价格差距 - 远端值 (0.15%)
fn default_price_gap_far() -> f64 {
    0.0015
}

/// 默认动态价格差距 - 近端值 (0.03%)
fn default_price_gap_near() -> f64 {
    0.0003
}

/// 默认动态价格差距 - 远端时间 (5分钟)
fn default_price_gap_far_secs() -> u32 {
    300
}

/// 默认动态价格差距 - 近端时间 (1分钟)
fn default_price_gap_near_secs() -> u32 {
    60
}

/// 默认止损价格 buffer (50bps = 0.5%)
fn default_stop_loss_price_buffer_bps() -> u32 {
    50
}

/// 默认止损使用市价单
fn default_stop_loss_use_market() -> bool {
    true
}

/// 默认限价单价格策略
fn default_limit_price_mode() -> String {
    "ask".to_string()
}

fn default_manual_trade_amount() -> f64 {
    10.0
}
fn default_reverse_gap_max() -> f64 {
    0.0025
}
fn default_reverse_min_seconds_left() -> u32 {
    300
}
fn default_reverse_max_seconds_left() -> u32 {
    660
}
fn default_reverse_bet_amount() -> f64 {
    12.0
}
fn default_reverse_max_orders_per_window() -> u32 {
    1
}
fn default_reverse_cooldown_secs() -> u32 {
    30
}

fn default_disabled_tokens() -> Vec<String> {
    vec![]
}
fn default_disabled_hours_utc() -> Vec<u32> {
    vec![]
}
fn default_max_position_size() -> f64 {
    0.0
}
fn default_max_window_capital() -> f64 {
    0.0
}

/// 数据目录路径
pub const DATA_DIR: &str = "examples/arb_strategy/data";
/// 配置文件路径
pub const CONFIG_FILE_PATH: &str = "examples/arb_strategy/data/config.json";
/// 交易记录文件路径
pub const TRADES_FILE_PATH: &str = "examples/arb_strategy/data/trades.json";
/// 统计数据文件路径
pub const STATS_FILE_PATH: &str = "examples/arb_strategy/data/stats.json";
/// 5 分钟策略配置文件路径
pub const CONFIG_5M_FILE_PATH: &str = "examples/arb_strategy/data/config_5m.json";
/// 15 分钟反转策略配置文件路径
pub const CONFIG_REVERSE_FILE_PATH: &str = "examples/arb_strategy/data/config_reverse.json";
/// 5 分钟反转策略配置文件路径
pub const CONFIG_5M_REVERSE_FILE_PATH: &str = "examples/arb_strategy/data/config_reverse_5m.json";
/// 5 分钟交易记录文件路径
pub const TRADES_5M_FILE_PATH: &str = "examples/arb_strategy/data/trades_5m.json";
/// 5 分钟统计数据文件路径
pub const STATS_5M_FILE_PATH: &str = "examples/arb_strategy/data/stats_5m.json";
/// 趋势跟踪策略配置
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrendStrategyConfig {
    /// 是否启用策略
    pub enabled: bool,
    /// 触发时机：剩余多少分钟时检查（默认 5 分钟）
    pub trigger_minutes_left: u32,
    /// 买入阈值：价格 > 此值才买入（默认 0.85 = 85¢）
    pub buy_threshold: f64,
    /// 最大买入价格：价格 > 此值不买入（默认 0.95 = 95¢，留盈利空间）
    pub max_buy_price: f64,
    /// 卖出阈值：价格达到此值卖出（默认 0.99 = 99¢）
    /// 特殊值：1.0 = 启用自动 Redeem 模式（等待结算后 redeem，不提前卖出）
    pub sell_threshold: f64,
    /// 订单类型：市价单或限价单
    pub order_type: OrderType,
    /// 总投资金额（pUSD）- 当 use_all_balance 为 false 时使用
    pub total_capital: f64,
    /// 是否使用全部余额（复投模式）
    pub use_all_balance: bool,
    /// 价格差距阈值（百分比）：|current - ptb| / ptb >= 此值才下单（0 = 禁用）
    /// 例如 0.005 表示需要 0.5% 的差距
    /// 注意：如果启用了动态价格差距（price_gap_dynamic = true），此值将被忽略
    pub price_gap_threshold: f64,
    /// 是否启用动态价格差距
    #[serde(default)]
    pub price_gap_dynamic: bool,
    /// 动态价格差距 - 远端值（剩余时间多时使用的较大阈值）
    /// 例如 0.0015 = 0.15%
    #[serde(default = "default_price_gap_far")]
    pub price_gap_far: f64,
    /// 动态价格差距 - 近端值（剩余时间少时使用的较小阈值）
    /// 例如 0.0003 = 0.03%
    #[serde(default = "default_price_gap_near")]
    pub price_gap_near: f64,
    /// 动态价格差距 - 远端时间（秒），剩余时间 >= 此值时使用远端阈值
    /// 默认 300 秒 = 5 分钟
    #[serde(default = "default_price_gap_far_secs")]
    pub price_gap_far_secs: u32,
    /// 动态价格差距 - 近端时间（秒），剩余时间 <= 此值时使用近端阈值
    /// 默认 60 秒 = 1 分钟
    #[serde(default = "default_price_gap_near_secs")]
    pub price_gap_near_secs: u32,
    /// 是否 Paper Trading（模拟交易）
    pub paper_trading: bool,
    /// 止损百分比：买入后价格下跌超过此比例自动止损卖出（0 = 禁用）
    /// 例如 0.05 表示下跌 5% 时止损
    #[serde(default)]
    pub stop_loss_pct: f64,
    /// 止损价格 buffer（基点）：止损卖出价 = best_bid * (1 - buffer)
    /// 例如 50 表示 0.5%，即以 best_bid 的 99.5% 挂单卖出
    /// 默认 0 = 使用 best_bid 原价
    #[serde(default = "default_stop_loss_price_buffer_bps")]
    pub stop_loss_price_buffer_bps: u32,
    /// 止损确认次数：需要连续 N 次检查都满足止损条件才执行
    /// 防止瞬时波动或小量砸盘触发止损
    /// 默认 3 次（约 3 秒，因为每秒检查一次）
    #[serde(default = "default_stop_loss_confirm_count")]
    pub stop_loss_confirm_count: u32,
    /// 买入确认次数：需要连续 N 次检查都满足买入条件才执行
    /// 防止瞬间假突破导致追高买入
    /// 默认 3 次（约 3 秒，主循环 ~1s/次）
    #[serde(default = "default_buy_confirm_count")]
    pub buy_confirm_count: u32,
    /// 止损是否使用市价单（FAK 模式，立即成交或取消）
    /// true = 市价单（推荐，最快速度卖出）
    /// false = 限价单（按 best_bid - buffer 挂单）
    /// 默认 true
    #[serde(default = "default_stop_loss_use_market")]
    pub stop_loss_use_market: bool,
    /// 自动 Redeem 检查间隔（分钟），窗口结束后每隔多少分钟检查一次
    /// 默认 2 分钟
    #[serde(default = "default_redeem_interval")]
    pub redeem_interval_minutes: u32,
    /// 限价单价格模式（仅限价单有效）
    /// - "ask": 使用 best_ask（卖盘最低价），立即成交但价格较高
    /// - "bid": 使用 best_bid（买盘最高价），挂单等待，可能更便宜但可能不成交
    /// 默认 "ask"
    #[serde(default = "default_limit_price_mode")]
    pub limit_price_mode: String,

    /// 手动交易固定金额（pUSD），前端按钮点击时使用
    #[serde(default = "default_manual_trade_amount")]
    pub manual_trade_amount: f64,

    // ==================== 反转策略配置 ====================
    /// 反转入场时允许的最大 PTB 偏离（百分比）
    #[serde(default = "default_reverse_gap_max")]
    pub reverse_gap_max: f64,
    /// 反转策略允许入场的最早剩余时间（秒）
    #[serde(default = "default_reverse_min_seconds_left")]
    pub reverse_min_seconds_left: u32,
    /// 反转策略允许入场的最晚剩余时间（秒）
    #[serde(default = "default_reverse_max_seconds_left")]
    pub reverse_max_seconds_left: u32,
    /// 反转策略固定单笔下注金额（pUSD）
    #[serde(default = "default_reverse_bet_amount")]
    pub reverse_bet_amount: f64,
    /// 反转策略每个窗口最多下单次数
    #[serde(default = "default_reverse_max_orders_per_window")]
    pub reverse_max_orders_per_window: u32,
    /// 反转策略同一 token 冷却时间（秒）
    #[serde(default = "default_reverse_cooldown_secs")]
    pub reverse_cooldown_secs: u32,

    // ==================== 动态仓位配置 ====================
    /// 禁用的 token 列表（不参与策略交易）
    #[serde(default = "default_disabled_tokens")]
    pub disabled_tokens: Vec<String>,

    /// 禁用的 UTC 小时列表（在这些时段不交易）
    /// 数据分析发现 02/11/12/14/16/20/21 UTC 为亏损时段
    #[serde(default = "default_disabled_hours_utc")]
    pub disabled_hours_utc: Vec<u32>,

    /// 单笔交易最大投入（pUSD），0 = 不限制
    #[serde(default = "default_max_position_size")]
    pub max_position_size: f64,

    /// 单窗口最大总投入（pUSD），0 = 不限制
    #[serde(default = "default_max_window_capital")]
    pub max_window_capital: f64,

    // ==================== Telegram 通知配置 ====================
    /// 是否启用 Telegram 推送
    #[serde(default)]
    pub telegram_enabled: bool,
    /// Telegram Bot Token
    #[serde(default)]
    pub telegram_bot_token: String,
    /// Telegram Chat ID
    #[serde(default)]
    pub telegram_chat_id: String,
}

impl Default for TrendStrategyConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            trigger_minutes_left: 5,
            buy_threshold: 0.85,           // 价格 > 85¢ 才买入
            max_buy_price: 0.95,           // 价格 > 95¢ 不买入（留4¢盈利空间）
            sell_threshold: 0.99,          // 1.0 = 自动 Redeem 模式
            order_type: OrderType::Market, // 默认市价单
            total_capital: 1000.0,
            use_all_balance: false,              // 默认使用固定金额
            price_gap_threshold: 0.0,            // 默认禁用（0 = 不检查差距）
            price_gap_dynamic: false,            // 默认不启用动态价格差距
            price_gap_far: 0.0015,               // 远端 0.15%
            price_gap_near: 0.0003,              // 近端 0.03%
            price_gap_far_secs: 300,             // 远端 5 分钟
            price_gap_near_secs: 60,             // 近端 1 分钟
            paper_trading: true,                 // 默认模拟模式
            stop_loss_pct: 0.0,                  // 默认禁用止损（0 = 不止损）
            stop_loss_price_buffer_bps: 50,      // 默认 50bps = 0.5%，止损价 = best_bid * 0.995
            stop_loss_confirm_count: 3,          // 默认需要连续 3 次确认才止损
            buy_confirm_count: 3,                // 默认需要连续 3 次确认才买入（防假突破）
            stop_loss_use_market: true,          // 默认使用市价单止损（FAK 模式）
            redeem_interval_minutes: 2,          // 默认 2 分钟检查一次 redeem
            limit_price_mode: "ask".to_string(), // 默认使用 best_ask（立即成交）
            manual_trade_amount: 10.0,
            reverse_gap_max: 0.0025,
            reverse_min_seconds_left: 300,
            reverse_max_seconds_left: 660,
            reverse_bet_amount: 12.0,
            reverse_max_orders_per_window: 1,
            reverse_cooldown_secs: 30,
            disabled_tokens: vec![],
            disabled_hours_utc: vec![],
            max_position_size: 0.0,
            max_window_capital: 0.0,
            telegram_enabled: false,
            telegram_bot_token: String::new(),
            telegram_chat_id: String::new(),
        }
    }
}

impl TrendStrategyConfig {
    /// 适合 5 分钟策略的默认配置
    pub fn default_5m() -> Self {
        Self {
            trigger_minutes_left: 2, // 5 分钟窗口只留 2 分钟
            price_gap_far_secs: 120, // 远端 2 分钟
            price_gap_near_secs: 30, // 近端 30 秒
            ..Self::default()
        }
    }

    /// 适合 15 分钟反转策略的默认配置
    pub fn default_reverse() -> Self {
        Self {
            enabled: false,
            trigger_minutes_left: 11,
            buy_threshold: 0.08,
            max_buy_price: 0.22,
            sell_threshold: 0.45,
            order_type: OrderType::Market,
            total_capital: 60.0,
            use_all_balance: false,
            price_gap_threshold: 0.0,
            price_gap_dynamic: false,
            paper_trading: true,
            stop_loss_pct: 0.60,
            stop_loss_price_buffer_bps: 50,
            stop_loss_confirm_count: 2,
            buy_confirm_count: 2,
            stop_loss_use_market: true,
            redeem_interval_minutes: 2,
            limit_price_mode: "ask".to_string(),
            manual_trade_amount: 12.0,
            reverse_gap_max: 0.0025,
            reverse_min_seconds_left: 300,
            reverse_max_seconds_left: 660,
            reverse_bet_amount: 12.0,
            reverse_max_orders_per_window: 1,
            reverse_cooldown_secs: 30,
            disabled_tokens: vec![],
            disabled_hours_utc: vec![],
            max_position_size: 12.0,
            max_window_capital: 24.0,
            telegram_enabled: false,
            telegram_bot_token: String::new(),
            telegram_chat_id: String::new(),
            ..Self::default()
        }
    }

    /// 适合 5 分钟反转策略的默认配置
    pub fn default_reverse_5m() -> Self {
        Self {
            trigger_minutes_left: 3,
            buy_threshold: 0.06,
            max_buy_price: 0.18,
            sell_threshold: 0.35,
            total_capital: 24.0,
            stop_loss_pct: 0.65,
            manual_trade_amount: 6.0,
            reverse_gap_max: 0.0015,
            reverse_min_seconds_left: 90,
            reverse_max_seconds_left: 210,
            reverse_bet_amount: 6.0,
            reverse_cooldown_secs: 15,
            max_position_size: 6.0,
            max_window_capital: 12.0,
            ..Self::default_reverse()
        }
    }

    /// 从文件加载配置，如果文件不存在则返回默认配置
    pub fn load_from_file() -> Self {
        let path = Path::new(CONFIG_FILE_PATH);
        if path.exists() {
            match std::fs::read_to_string(path) {
                Ok(content) => match serde_json::from_str::<TrendStrategyConfig>(&content) {
                    Ok(config) => {
                        println!("✅ 从 {} 加载策略配置", CONFIG_FILE_PATH);
                        return config;
                    }
                    Err(e) => {
                        println!("⚠️ 解析配置文件失败: {}, 使用默认配置", e);
                    }
                },
                Err(e) => {
                    println!("⚠️ 读取配置文件失败: {}, 使用默认配置", e);
                }
            }
        } else {
            println!("ℹ️ 配置文件不存在，使用默认配置");
        }
        Self::default()
    }

    /// 保存配置到文件
    pub fn save_to_file(&self) -> Result<(), String> {
        // 确保数据目录存在
        ensure_data_dir();

        match serde_json::to_string_pretty(self) {
            Ok(json) => match std::fs::write(CONFIG_FILE_PATH, json) {
                Ok(_) => {
                    println!("💾 策略配置已保存到 {}", CONFIG_FILE_PATH);
                    Ok(())
                }
                Err(e) => Err(format!("写入配置文件失败: {}", e)),
            },
            Err(e) => Err(format!("序列化配置失败: {}", e)),
        }
    }
}

/// 从 5 分钟配置文件加载
pub fn load_5m_config() -> TrendStrategyConfig {
    let path = Path::new(CONFIG_5M_FILE_PATH);
    if path.exists() {
        match std::fs::read_to_string(path) {
            Ok(content) => match serde_json::from_str::<TrendStrategyConfig>(&content) {
                Ok(config) => {
                    println!("✅ 从 {} 加载 5m 策略配置", CONFIG_5M_FILE_PATH);
                    return config;
                }
                Err(e) => println!("⚠️ 解析 5m 配置文件失败: {}", e),
            },
            Err(e) => println!("⚠️ 读取 5m 配置文件失败: {}", e),
        }
    }
    TrendStrategyConfig::default_5m()
}

/// 保存 5 分钟策略配置
pub fn save_5m_config(config: &TrendStrategyConfig) -> Result<(), String> {
    ensure_data_dir();
    let json = serde_json::to_string_pretty(config).map_err(|e| format!("序列化失败: {}", e))?;
    std::fs::write(CONFIG_5M_FILE_PATH, json).map_err(|e| format!("写入失败: {}", e))?;
    Ok(())
}

/// 从 15 分钟反转配置文件加载
pub fn load_reverse_config() -> TrendStrategyConfig {
    let path = Path::new(CONFIG_REVERSE_FILE_PATH);
    if path.exists() {
        match std::fs::read_to_string(path) {
            Ok(content) => match serde_json::from_str::<TrendStrategyConfig>(&content) {
                Ok(config) => {
                    println!("✅ 从 {} 加载 15m 反转策略配置", CONFIG_REVERSE_FILE_PATH);
                    return config;
                }
                Err(e) => println!("⚠️ 解析 15m 反转配置文件失败: {}", e),
            },
            Err(e) => println!("⚠️ 读取 15m 反转配置文件失败: {}", e),
        }
    }
    TrendStrategyConfig::default_reverse()
}

/// 保存 15 分钟反转策略配置
pub fn save_reverse_config(config: &TrendStrategyConfig) -> Result<(), String> {
    ensure_data_dir();
    let json = serde_json::to_string_pretty(config).map_err(|e| format!("序列化失败: {}", e))?;
    std::fs::write(CONFIG_REVERSE_FILE_PATH, json).map_err(|e| format!("写入失败: {}", e))?;
    Ok(())
}

/// 从 5 分钟反转配置文件加载
pub fn load_5m_reverse_config() -> TrendStrategyConfig {
    let path = Path::new(CONFIG_5M_REVERSE_FILE_PATH);
    if path.exists() {
        match std::fs::read_to_string(path) {
            Ok(content) => match serde_json::from_str::<TrendStrategyConfig>(&content) {
                Ok(config) => {
                    println!("✅ 从 {} 加载 5m 反转策略配置", CONFIG_5M_REVERSE_FILE_PATH);
                    return config;
                }
                Err(e) => println!("⚠️ 解析 5m 反转配置文件失败: {}", e),
            },
            Err(e) => println!("⚠️ 读取 5m 反转配置文件失败: {}", e),
        }
    }
    TrendStrategyConfig::default_reverse_5m()
}

/// 保存 5 分钟反转策略配置
pub fn save_5m_reverse_config(config: &TrendStrategyConfig) -> Result<(), String> {
    ensure_data_dir();
    let json = serde_json::to_string_pretty(config).map_err(|e| format!("序列化失败: {}", e))?;
    std::fs::write(CONFIG_5M_REVERSE_FILE_PATH, json).map_err(|e| format!("写入失败: {}", e))?;
    Ok(())
}

/// 加载 5 分钟交易记录
pub fn load_5m_trades() -> Vec<TrendTradeRecord> {
    let path = Path::new(TRADES_5M_FILE_PATH);
    if path.exists() {
        if let Ok(content) = std::fs::read_to_string(path) {
            let trimmed = content.trim();
            if trimmed.is_empty() {
                return Vec::new();
            }
            match serde_json::from_str::<Vec<TrendTradeRecord>>(trimmed) {
                Ok(trades) => {
                    println!(
                        "✅ 从 {} 加载 {} 条 5m 交易记录",
                        TRADES_5M_FILE_PATH,
                        trades.len()
                    );
                    return trades;
                }
                Err(e) => {
                    println!("⚠️ 解析 5m 交易记录失败: {}", e);
                }
            }
        }
    }
    Vec::new()
}

/// 保存 5 分钟交易记录
pub fn save_5m_trades(trades: &[TrendTradeRecord]) -> Result<(), String> {
    ensure_data_dir();
    let json = serde_json::to_string_pretty(trades).map_err(|e| format!("序列化失败: {}", e))?;
    std::fs::write(TRADES_5M_FILE_PATH, json).map_err(|e| format!("写入失败: {}", e))?;
    Ok(())
}

/// 加载 5 分钟统计数据
pub fn load_5m_stats() -> StrategyStats {
    let path = Path::new(STATS_5M_FILE_PATH);
    if path.exists() {
        if let Ok(content) = std::fs::read_to_string(path) {
            let trimmed = content.trim();
            if !trimmed.is_empty() {
                if let Ok(stats) = serde_json::from_str::<StrategyStats>(trimmed) {
                    return stats;
                }
            }
        }
    }
    StrategyStats::default()
}

/// 保存 5 分钟统计数据
pub fn save_5m_stats(stats: &StrategyStats) -> Result<(), String> {
    ensure_data_dir();
    let json = serde_json::to_string_pretty(stats).map_err(|e| format!("序列化失败: {}", e))?;
    std::fs::write(STATS_5M_FILE_PATH, json).map_err(|e| format!("写入失败: {}", e))?;
    Ok(())
}

/// 确保数据目录存在
pub fn ensure_data_dir() {
    let path = Path::new(DATA_DIR);
    if !path.exists() {
        if let Err(e) = std::fs::create_dir_all(path) {
            eprintln!("⚠️ 创建数据目录失败: {}", e);
        }
    }
}

/// 加载交易记录
pub fn load_trades() -> Vec<TrendTradeRecord> {
    let path = Path::new(TRADES_FILE_PATH);
    if path.exists() {
        match std::fs::read_to_string(path) {
            Ok(content) => {
                let trimmed = content.trim();
                if trimmed.is_empty() {
                    return Vec::new();
                }
                match serde_json::from_str::<Vec<TrendTradeRecord>>(trimmed) {
                    Ok(trades) => {
                        println!(
                            "✅ 从 {} 加载 {} 条交易记录",
                            TRADES_FILE_PATH,
                            trades.len()
                        );
                        return trades;
                    }
                    Err(e) => {
                        println!("⚠️ 解析交易记录失败: {}", e);
                    }
                }
            }
            Err(e) => {
                println!("⚠️ 读取交易记录失败: {}", e);
            }
        }
    }
    Vec::new()
}

/// 保存交易记录
pub fn save_trades(trades: &[TrendTradeRecord]) -> Result<(), String> {
    ensure_data_dir();

    match serde_json::to_string_pretty(trades) {
        Ok(json) => match std::fs::write(TRADES_FILE_PATH, json) {
            Ok(_) => Ok(()),
            Err(e) => Err(format!("写入交易记录失败: {}", e)),
        },
        Err(e) => Err(format!("序列化交易记录失败: {}", e)),
    }
}

/// 加载统计数据（始终从 trades.json 重算，确保一致性）
pub fn load_stats() -> StrategyStats {
    let trades = load_trades();
    if trades.is_empty() {
        // 无交易记录时回退到 stats.json
        let path = Path::new(STATS_FILE_PATH);
        if path.exists() {
            if let Ok(content) = std::fs::read_to_string(path) {
                let trimmed = content.trim();
                if !trimmed.is_empty() {
                    if let Ok(s) = serde_json::from_str::<StrategyStats>(trimmed) {
                        println!("✅ 从 {} 加载统计数据（无交易记录）", STATS_FILE_PATH);
                        return s;
                    }
                }
            }
        }
        return StrategyStats::default();
    }

    let stats = recalculate_all_stats(&trades);
    println!(
        "🔧 统计数据已从交易记录重算: {} 笔结算, 投入=${:.2}, 回收=${:.2}, 净利=${:.2}",
        stats.total_trades, stats.total_spent, stats.total_redeemed, stats.total_profit
    );
    let _ = save_stats(&stats);
    stats
}

/// 从交易记录重算所有统计数据（唯一真相来源）
///
/// 所有 stats 字段均从 trades 推导，消除增量更新漂移。
/// 解决的问题：
/// - total_spent/total_redeemed 与 total_invested/total_profit 双系统不一致
/// - 增量更新 + 持久化不原子导致崩溃后数据丢失
/// - 部分止损后 trade.cost 被修改导致原始成本丢失
pub fn recalculate_all_stats(trades: &[TrendTradeRecord]) -> StrategyStats {
    use crate::arb_strategy::types::TrendTradeStatus;

    let mut total_trades = 0_u32;
    let mut winning_trades = 0_u32;
    let mut losing_trades = 0_u32;
    let mut total_invested = 0.0_f64;
    let mut total_profit = 0.0_f64;
    let mut total_spent = 0.0_f64;
    let mut total_redeemed = 0.0_f64;

    for trade in trades {
        if trade.is_paper {
            continue;
        }

        // 重建原始买入成本：部分止损/紧急出清会扣减 trade.cost，需加回
        // 匹配 "stop_loss"(15m/5m) 和 "emergency"(紧急部分卖出)
        let partial_sell_cost: f64 = trade
            .events
            .iter()
            .filter(|e| e.event_type.contains("stop_loss") || e.event_type.contains("emergency"))
            .map(|e| e.shares * trade.buy_price)
            .sum();
        let original_cost = trade.cost + partial_sell_cost;

        total_spent += original_cost;

        if matches!(
            &trade.status,
            TrendTradeStatus::Holding | TrendTradeStatus::WaitingRedeem
        ) {
            continue;
        }

        // --- 已结算交易 ---
        total_trades += 1;
        total_invested += original_cost;

        if let Some(profit) = trade.profit {
            total_profit += profit;
            if profit >= 0.0 {
                winning_trades += 1;
            } else {
                losing_trades += 1;
            }
        }

        // 计算实际回收金额（止损/紧急卖出部分）
        let stop_loss_value: f64 = trade
            .events
            .iter()
            .filter(|e| e.event_type.contains("stop_loss") || e.event_type.contains("emergency"))
            .map(|e| e.shares * e.price)
            .sum();

        match &trade.status {
            TrendTradeStatus::Won | TrendTradeStatus::Redeemed => {
                total_redeemed += trade.shares + stop_loss_value;
            }
            TrendTradeStatus::SoldAt99 => {
                if let Some(sp) = trade.sell_price {
                    total_redeemed += trade.shares * sp + stop_loss_value;
                }
            }
            TrendTradeStatus::StopLoss => {
                if let Some(sp) = trade.sell_price {
                    total_redeemed += trade.shares * sp;
                }
            }
            TrendTradeStatus::PartialStopLossWon => {
                total_redeemed += trade.shares + stop_loss_value;
            }
            TrendTradeStatus::PartialStopLossLost => {
                total_redeemed += stop_loss_value;
            }
            TrendTradeStatus::Lost => {}
            _ => {}
        }
    }

    let win_rate = if total_trades > 0 {
        winning_trades as f64 / total_trades as f64 * 100.0
    } else {
        0.0
    };
    let avg_profit_per_trade = if total_trades > 0 {
        total_profit / total_trades as f64
    } else {
        0.0
    };

    StrategyStats {
        total_trades,
        winning_trades,
        losing_trades,
        total_invested,
        total_profit,
        win_rate,
        avg_profit_per_trade,
        total_spent,
        total_redeemed,
    }
}

/// 保存统计数据
pub fn save_stats(stats: &StrategyStats) -> Result<(), String> {
    ensure_data_dir();

    match serde_json::to_string_pretty(stats) {
        Ok(json) => match std::fs::write(STATS_FILE_PATH, json) {
            Ok(_) => Ok(()),
            Err(e) => Err(format!("写入统计数据失败: {}", e)),
        },
        Err(e) => Err(format!("序列化统计数据失败: {}", e)),
    }
}
