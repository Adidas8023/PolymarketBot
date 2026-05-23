//! 趋势跟踪套利策略模块
//!
//! 模块结构:
//! - types: 数据结构定义
//! - config: 策略配置管理
//! - state: 应用状态
//! - utils: 工具函数
//! - market: 市场数据获取
//! - trade: 交易执行
//! - clob_client: CLOB 客户端管理（缓存复用）
//! - monitor: 价格和订单簿监控
//! - strategy: 策略逻辑
//! - api: HTTP API 处理函数
//! - wallet: 钱包相关功能
//! - funding: USDC.e -> pUSD 入金/包装
//! - approval: 授权检查
//! - console: 终端 UI 渲染

pub mod api;
pub mod approval;
pub mod clob_client;
pub mod config;
pub mod console;
pub mod funding;
pub mod market;
pub mod monitor;
pub mod onchainos_executor;
pub mod state;
pub mod strategy;
pub mod strategy_5m;
pub mod telegram;
pub mod trade;
pub mod types;
pub mod utils;
pub mod wallet;
