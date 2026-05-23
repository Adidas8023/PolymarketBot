//! 应用状态管理

use dashmap::DashMap;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicI64};
use tokio::sync::{RwLock, broadcast};

/// 单条价格记录
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct PriceTick {
    pub price: f64,
    pub timestamp_ms: i64,
}

/// 价格历史缓冲区（per token，保留最近 15 分钟）
const PRICE_BUFFER_MAX_AGE_MS: i64 = 15 * 60 * 1000;

#[derive(Debug, Clone, Default)]
pub struct PriceBuffer {
    pub ticks: VecDeque<PriceTick>,
}

impl PriceBuffer {
    pub fn push(&mut self, price: f64, timestamp_ms: i64) {
        self.ticks.push_back(PriceTick {
            price,
            timestamp_ms,
        });
        let cutoff = timestamp_ms - PRICE_BUFFER_MAX_AGE_MS;
        while self
            .ticks
            .front()
            .map_or(false, |t| t.timestamp_ms < cutoff)
        {
            self.ticks.pop_front();
        }
    }

    /// 获取 N 毫秒前的价格（取最近的一条）
    #[allow(dead_code)]
    pub fn price_at_ago(&self, now_ms: i64, ago_ms: i64) -> Option<f64> {
        let target = now_ms - ago_ms;
        self.ticks
            .iter()
            .rev()
            .find(|t| t.timestamp_ms <= target)
            .map(|t| t.price)
    }

    /// 获取最近 N 毫秒内的所有价格
    #[allow(dead_code)]
    pub fn prices_in_last(&self, now_ms: i64, duration_ms: i64) -> Vec<f64> {
        let cutoff = now_ms - duration_ms;
        self.ticks
            .iter()
            .filter(|t| t.timestamp_ms >= cutoff)
            .map(|t| t.price)
            .collect()
    }
}

use crate::arb_strategy::config::TrendStrategyConfig;
use crate::arb_strategy::monitor::user_channel::{OrderStatusCache, TradeEvent};
use crate::arb_strategy::types::{
    GapStatusUpdate, LogEvent, MarketData, OrderbookUpdate, PositionInfo, PriceUpdate,
    StrategyStats, TrendTradeRecord,
};

/// 应用状态
pub struct AppState {
    /// 当前市场数据
    pub markets: RwLock<HashMap<String, MarketData>>,
    /// 趋势策略配置
    pub trend_config: RwLock<TrendStrategyConfig>,
    /// 15 分钟反转策略配置
    pub reverse_config: RwLock<TrendStrategyConfig>,
    /// 订单簿广播通道
    pub orderbook_tx: broadcast::Sender<OrderbookUpdate>,
    /// 价格广播通道
    pub price_tx: broadcast::Sender<PriceUpdate>,
    /// 趋势交易广播通道
    pub trend_trade_tx: broadcast::Sender<TrendTradeRecord>,
    /// 系统日志广播通道
    pub log_tx: broadcast::Sender<LogEvent>,
    /// 价格差距状态广播通道
    pub gap_status_tx: broadcast::Sender<GapStatusUpdate>,
    /// 交易事件广播通道（WebSocket User Channel 推送）
    pub trade_event_tx: broadcast::Sender<TradeEvent>,
    /// Price to Beat（每个窗口开始时的价格）
    pub price_to_beat: RwLock<HashMap<String, f64>>,
    /// 当前 Chainlink 价格（实时更新）
    pub current_prices: RwLock<HashMap<String, f64>>,
    /// 当前窗口时间戳
    pub current_window: RwLock<i64>,
    /// 钱包地址（如果已配置）
    pub wallet_address: RwLock<Option<String>>,
    /// 趋势交易记录
    pub trend_trades: RwLock<Vec<TrendTradeRecord>>,
    /// 策略统计
    pub strategy_stats: RwLock<StrategyStats>,
    /// 最新订单簿数据（用于策略判断）
    pub latest_orderbook: RwLock<HashMap<String, HashMap<String, OrderbookUpdate>>>,
    /// WebSocket 最后更新时间戳（毫秒）
    pub ws_last_update: AtomicI64,
    /// WebSocket 重连请求标志
    pub ws_reconnect_requested: AtomicBool,
    /// 止损确认计数器（交易 ID -> 连续确认次数）
    /// 用于防止瞬时波动或小量砸盘触发止损
    pub stop_loss_confirmations: RwLock<HashMap<String, u32>>,
    /// 订单状态缓存（WebSocket User Channel 实时更新）
    /// order_id -> OrderStatusCache
    pub order_status_cache: DashMap<String, OrderStatusCache>,
    /// 持仓缓存（WebSocket 成交推送实时更新）
    /// token_id -> 持仓数量
    pub positions_cache: DashMap<String, f64>,
    /// 持仓缓存最后校准时间（毫秒）
    pub positions_last_sync: AtomicI64,

    // ==================== 5 分钟策略状态 ====================
    /// 5 分钟市场数据
    pub markets_5m: RwLock<HashMap<String, MarketData>>,
    /// 5 分钟策略配置
    pub trend_config_5m: RwLock<TrendStrategyConfig>,
    /// 5 分钟反转策略配置
    pub reverse_config_5m: RwLock<TrendStrategyConfig>,
    /// 5 分钟订单簿广播通道
    pub orderbook_5m_tx: broadcast::Sender<OrderbookUpdate>,
    /// 5 分钟趋势交易广播通道
    pub trend_trade_5m_tx: broadcast::Sender<TrendTradeRecord>,
    /// 5 分钟 Price to Beat
    pub price_to_beat_5m: RwLock<HashMap<String, f64>>,
    /// 5 分钟当前窗口时间戳
    pub current_window_5m: RwLock<i64>,
    /// 5 分钟趋势交易记录
    pub trend_trades_5m: RwLock<Vec<TrendTradeRecord>>,
    /// 5 分钟策略统计
    pub strategy_stats_5m: RwLock<StrategyStats>,
    /// 5 分钟最新订单簿数据
    pub latest_orderbook_5m: RwLock<HashMap<String, HashMap<String, OrderbookUpdate>>>,
    /// 5 分钟止损确认计数器
    pub stop_loss_confirmations_5m: RwLock<HashMap<String, u32>>,

    // ==================== 价格历史（动态仓位用）====================
    /// Chainlink 价格历史缓冲区（token -> PriceBuffer）
    pub price_history: RwLock<HashMap<String, PriceBuffer>>,

    // ==================== 持仓缓存（Data API）====================
    /// 缓存的持仓数据（后台定时刷新，避免每次请求都查 Data API）
    pub all_positions_cache: RwLock<Vec<PositionInfo>>,
    /// 持仓缓存上次更新时间戳（秒）
    pub all_positions_cache_ts: AtomicI64,
}
