//! 数据结构定义

use polymarket_client_sdk_v2::clob::types::OrderStatusType;
use serde::{Deserialize, Serialize};

fn default_strategy_mode() -> String {
    "trend".to_string()
}

/// 系统日志事件（推送到前端）
#[derive(Debug, Clone, Serialize)]
pub struct LogEvent {
    /// 日志类型: trade, success, warning, error, info
    pub log_type: String,
    /// 图标 emoji
    pub icon: String,
    /// 主消息
    pub message: String,
    /// 详细信息（可选）
    pub details: Option<String>,
    /// 时间戳（毫秒）
    pub timestamp: i64,
}

impl LogEvent {
    pub fn trade(icon: &str, message: impl Into<String>, details: Option<String>) -> Self {
        Self {
            log_type: "trade".to_string(),
            icon: icon.to_string(),
            message: message.into(),
            details,
            timestamp: chrono::Utc::now().timestamp_millis(),
        }
    }

    pub fn success(message: impl Into<String>, details: Option<String>) -> Self {
        Self {
            log_type: "success".to_string(),
            icon: "✅".to_string(),
            message: message.into(),
            details,
            timestamp: chrono::Utc::now().timestamp_millis(),
        }
    }

    pub fn warning(message: impl Into<String>, details: Option<String>) -> Self {
        Self {
            log_type: "warning".to_string(),
            icon: "⚠️".to_string(),
            message: message.into(),
            details,
            timestamp: chrono::Utc::now().timestamp_millis(),
        }
    }

    pub fn error(message: impl Into<String>, details: Option<String>) -> Self {
        Self {
            log_type: "error".to_string(),
            icon: "❌".to_string(),
            message: message.into(),
            details,
            timestamp: chrono::Utc::now().timestamp_millis(),
        }
    }

    #[allow(dead_code)]
    pub fn info(message: impl Into<String>, details: Option<String>) -> Self {
        Self {
            log_type: "info".to_string(),
            icon: "ℹ️".to_string(),
            message: message.into(),
            details,
            timestamp: chrono::Utc::now().timestamp_millis(),
        }
    }
}

/// 钱包信息
#[derive(Debug, Clone, Serialize)]
pub struct WalletInfo {
    pub address: String,
    pub owner_address: Option<String>,
    pub signature_type: Option<String>,
    pub is_api_only_address: bool,
    pub funding_note: Option<String>,
    pub order_executor: String,
    pub usdc_balance: f64,
    pub is_configured: bool,
    pub error: Option<String>,
}

/// 订单类型
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum OrderType {
    Market, // 市价单：立即以最佳价格成交
    Limit,  // 限价单：以指定阈值价格挂单
}

/// 交易执行结果（包含订单成交状态）
/// 部分字段预留用于调试和未来扩展
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct TradeResult {
    /// 订单 ID
    pub order_id: String,
    /// 订单状态 (Live/Matched/Canceled/Unmatched)
    pub status: OrderStatusType,
    /// 实际成交数量 (shares)
    pub filled_shares: f64,
    /// 实际成交金额 (pUSD)
    pub filled_amount: f64,
    /// 是否已上链 (transaction_hashes 非空)
    pub is_on_chain: bool,
    /// 链上交易哈希
    pub transaction_hashes: Vec<String>,
}

/// 趋势交易记录
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrendTradeRecord {
    pub id: String,
    pub token: String, // "BTC", "ETH", etc.
    pub side: String,  // "UP" or "DOWN"
    #[serde(default = "default_strategy_mode")]
    pub strategy_mode: String, // "trend" or "reverse"
    #[serde(default)]
    pub signal_side: Option<String>, // 原始信号方向（反转策略时有值）
    pub window_timestamp: i64, // 15 分钟窗口时间戳
    pub buy_price: f64, // 买入价格
    pub sell_price: Option<f64>, // 卖出价格（如果已卖出）
    pub shares: f64,   // 买入数量
    pub cost: f64,     // 成本 (pUSD)
    pub profit: Option<f64>, // 利润
    pub profit_pct: Option<f64>, // 利润率
    pub status: TrendTradeStatus,
    pub is_paper: bool, // 是否模拟交易
    pub created_at: i64,
    pub settled_at: Option<i64>,
    pub window_end_time: String, // 窗口结束时间（用于显示）
    pub event_slug: String,      // Polymarket 事件 slug（用于链接）

    /// ★ 链上 token_id（唯一标识一个 outcome token）
    #[serde(default)]
    pub asset: String,

    // 🔧 新增：订单追踪字段
    /// 买单是否待确认（限价单 Live 状态）
    #[serde(default)]
    pub buy_pending: bool,
    /// 卖单 ID（用于追踪 99¢ 卖出挂单）
    #[serde(default)]
    pub pending_sell_order_id: Option<String>,
    /// 卖单创建时间戳（用于超时取消）
    #[serde(default)]
    pub pending_sell_created_at: Option<i64>,
    /// 链上交易哈希列表
    #[serde(default)]
    pub tx_hashes: Vec<String>,

    // 🔧 新增：交易事件历史
    /// 交易事件列表（买入、止损、结算等）
    #[serde(default)]
    pub events: Vec<TradeEvent>,

    // 🔧 新增：部分成交跟踪
    /// 原始下单数量（用于跟踪部分成交）
    #[serde(default)]
    pub original_shares: f64,
    /// 剩余挂单数量（部分成交后未成交的部分）
    #[serde(default)]
    pub pending_shares: f64,

    /// 已实现盈亏（止损/部分卖出累计）
    #[serde(default)]
    pub realized_pnl: f64,
}

/// 趋势交易状态
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum TrendTradeStatus {
    Holding,             // 持有中
    SoldAt99,            // 在 99¢ 卖出
    StopLoss,            // 止损卖出（全部）
    Won,                 // 结算获胜（$1）
    Lost,                // 结算失败（$0）
    WaitingRedeem,       // 等待 Redeem（sell_threshold=1 模式）
    Redeemed,            // 已 Redeem
    PartialStopLossWon,  // 部分止损 + 押对了（官方结果一致）
    PartialStopLossLost, // 部分止损 + 押错了（官方结果不一致）
}

/// 交易事件（用于记录订单的详细历史）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeEvent {
    /// 事件类型: buy, partial_buy, stop_loss, sell_99, settle_win, settle_loss
    pub event_type: String,
    /// 涉及股数
    pub shares: f64,
    /// 成交价格
    pub price: f64,
    /// 本次事件盈亏
    pub pnl: f64,
    /// 时间戳
    pub timestamp: i64,
    /// 订单 ID（可选）
    #[serde(default)]
    pub order_id: Option<String>,
    /// 链上交易哈希（可选）
    #[serde(default)]
    pub tx_hash: Option<String>,
}

/// 策略统计
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct StrategyStats {
    pub total_trades: u32,
    pub winning_trades: u32,
    pub losing_trades: u32,
    pub total_invested: f64,
    pub total_profit: f64,
    pub win_rate: f64,
    pub avg_profit_per_trade: f64,
    /// 实际花费金额（累计买入成本）
    #[serde(default)]
    pub total_spent: f64,
    /// 实际 Redeem 金额（累计 redeem 收入）
    #[serde(default)]
    pub total_redeemed: f64,
}

/// 价格更新（来自 Chainlink）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriceUpdate {
    pub token: String, // "BTC", "ETH", "SOL", "XRP"
    pub price: f64,    // 当前 USD 价格
    pub timestamp: i64,
    pub price_to_beat: Option<f64>,    // 15min 窗口 PTB
    pub price_to_beat_5m: Option<f64>, // 5min 窗口 PTB
}

/// 价格差距状态更新（推送到前端）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GapStatusUpdate {
    pub token: String,           // "BTC", "ETH", "SOL", "XRP"
    pub current_threshold: f64,  // 当前动态阈值（百分比，如 0.0015 = 0.15%）
    pub actual_gap: f64,         // 实际价格差距（百分比）
    pub is_qualified: bool,      // 是否达标
    pub direction_correct: bool, // 方向是否正确（UP需要current>PTB）
    pub side: String,            // "UP" 或 "DOWN" 或 "NONE"
    pub seconds_left: i64,       // 剩余秒数
    pub timestamp: i64,
}

/// 市场数据
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketData {
    pub token: String,
    pub title: String,
    pub slug: String,
    pub up_token_id: String,
    pub down_token_id: String,
    pub active: bool,
    pub accepting_orders: bool,
    pub window_start: String,
    pub window_end: String,
    /// 窗口开始的精确 UTC 时间戳（毫秒）
    pub event_start_timestamp: Option<i64>,
    /// 从 API 获取的 Price to Beat（窗口开始时的价格）
    pub price_to_beat: Option<f64>,
}

/// 订单簿更新
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderbookUpdate {
    pub token: String,
    pub side: String, // "UP" or "DOWN"
    pub bids: Vec<OrderLevel>,
    pub asks: Vec<OrderLevel>,
    pub best_bid: Option<f64>,
    pub best_ask: Option<f64>,
    pub spread: Option<f64>,
    pub timestamp: i64,
}

/// 订单档位
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderLevel {
    pub price: f64,
    pub size: f64,
}

/// 可 Redeem 的仓位
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RedeemablePosition {
    pub asset: String,
    pub condition_id: String,
    pub size: f64,
    pub title: String,
    pub outcome: String,
    pub outcome_index: i32,
    pub current_value: f64,
    pub event_slug: String,
}

/// Redeem 响应
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RedeemResponse {
    pub success: bool,
    pub message: String,
    pub redeemed_count: usize,
    pub total_value: f64,
}

/// Approval 状态
#[derive(Debug, Clone, Serialize, Deserialize)]
#[allow(dead_code)]
pub struct ApprovalStatus {
    pub contract_name: String,
    pub contract_address: String,
    pub usdc_approved: bool,
    pub ctf_approved: bool,
}

/// Approve 响应
#[derive(Debug, Clone, Serialize, Deserialize)]
#[allow(dead_code)]
pub struct ApproveResponse {
    pub success: bool,
    pub message: String,
    pub tx_hashes: Vec<String>,
}

/// 持仓信息（用于展示所有持仓）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PositionInfo {
    pub asset: String,
    pub condition_id: String,
    pub title: String,
    pub outcome: String, // "Up" or "Down"
    pub outcome_index: i32,
    pub size: f64,          // 持仓数量
    pub avg_price: f64,     // 买入均价
    pub cur_price: f64,     // 当前价格
    pub initial_value: f64, // 买入成本
    pub current_value: f64, // 当前价值
    pub pnl: f64,           // 盈亏金额
    pub pnl_pct: f64,       // 盈亏百分比
    pub redeemable: bool,   // 是否可 redeem
    pub event_slug: String,
}

/// Sell All 响应
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SellAllResponse {
    pub success: bool,
    pub message: String,
    pub sold_count: usize,
    pub skipped_count: usize,
    pub total_value: f64,
    pub orders: Vec<SellOrderResult>,
}

/// 单个卖出订单结果
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SellOrderResult {
    pub title: String,
    pub outcome: String,
    pub size: f64,
    pub price: f64,
    pub order_id: Option<String>,
    pub success: bool,
    pub error: Option<String>,
    pub chain_balance: Option<f64>,
    pub clob_allowance: Option<f64>,
}
