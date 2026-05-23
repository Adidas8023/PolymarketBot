//! Console 渲染模块
//!
//! 实现固定表格 + 滚动日志的终端 UI
//! - 顶部: 4 币种状态表格（覆盖刷新，不滚动）
//! - 下方: 分类日志流（滚动输出，节流去重）
//! - 同时写入日志文件 (examples/arb_strategy/data/console.log)
//!
//! 注意：仅在 TTY 环境下启用表格覆盖刷新，非 TTY 时使用简化日志模式

use chrono::Utc;
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, IsTerminal, Write, stdout};
use std::sync::LazyLock;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use tokio::sync::mpsc;

/// 是否是 TTY（终端）环境
static IS_TTY: LazyLock<bool> = LazyLock::new(|| stdout().is_terminal());
/// 表格是否已初始化
static TABLE_INITIALIZED: AtomicBool = AtomicBool::new(false);
/// 上次刷新表格时间
static LAST_TABLE_REFRESH: AtomicI64 = AtomicI64::new(0);

/// 日志文件路径
const LOG_FILE_PATH: &str = "examples/arb_strategy/data/console.log";

/// 日志文件写入器
static LOG_FILE: LazyLock<Mutex<Option<BufWriter<File>>>> = LazyLock::new(|| {
    // 打开或创建日志文件（追加模式）
    match OpenOptions::new()
        .create(true)
        .append(true)
        .open(LOG_FILE_PATH)
    {
        Ok(file) => Mutex::new(Some(BufWriter::new(file))),
        Err(e) => {
            eprintln!("⚠️ 无法打开日志文件 {}: {}", LOG_FILE_PATH, e);
            Mutex::new(None)
        }
    }
});

/// 写入日志文件（去除 ANSI 颜色码）
fn write_to_log_file(msg: &str) {
    // 去除 ANSI 转义序列
    let clean_msg = strip_ansi_codes(msg);

    if let Ok(mut guard) = LOG_FILE.lock() {
        if let Some(ref mut writer) = *guard {
            let now = Utc::now();
            let timestamp = now.format("%Y-%m-%d %H:%M:%S").to_string();
            let _ = writeln!(writer, "[{}] {}", timestamp, clean_msg);
            let _ = writer.flush();
        }
    }
}

/// 去除 ANSI 转义序列
fn strip_ansi_codes(s: &str) -> String {
    let mut result = String::with_capacity(s.len());
    let mut chars = s.chars().peekable();

    while let Some(c) = chars.next() {
        if c == '\x1b' {
            // 跳过 ANSI 序列 (ESC [ ... m)
            if chars.peek() == Some(&'[') {
                chars.next(); // 跳过 '['
                while let Some(&next) = chars.peek() {
                    chars.next();
                    if next.is_alphabetic() {
                        break;
                    }
                }
            }
        } else {
            result.push(c);
        }
    }
    result
}

/// Console 事件类型
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub enum ConsoleEvent {
    /// 更新币种状态行
    TokenStatus(TokenStatusRow),
    /// 窗口信息更新
    WindowInfo(WindowInfoData),
    /// 交易事件（买入/卖出）
    Trade(TradeLogData),
    /// 成交确认
    Fill(FillLogData),
    /// 止损事件
    StopLoss(StopLossLogData),
    /// 结算事件
    Settle(SettleLogData),
    /// Redeem 事件
    Redeem(RedeemLogData),
    /// WebSocket 事件
    WsEvent(WsLogData),
    /// 余额更新
    Balance(BalanceLogData),
    /// 通用信息
    Info(String),
    /// 警告
    Warning(String),
    /// 错误
    Error(String),
    /// 重置表格（窗口切换时）
    ResetTable,
}

/// 币种状态行数据
#[derive(Debug, Clone, Default)]
#[allow(dead_code)]
pub struct TokenStatusRow {
    pub token: String,           // BTC/ETH/SOL/XRP
    pub side: String,            // UP/DOWN/-
    pub price: f64,              // 买入价格（¢）
    pub gap: f64,                // 价格差距 %
    pub threshold: f64,          // 阈值 %
    pub chainlink: f64,          // Chainlink 当前价格
    pub ptb: f64,                // Price to Beat
    pub status: String,          // 状态文字
    pub status_type: StatusType, // 状态类型（决定颜色）
    pub pnl: Option<f64>,        // 当前持仓盈亏
}

/// 状态类型（决定颜色）
#[derive(Debug, Clone, Default, PartialEq)]
pub enum StatusType {
    #[default]
    None, // 灰色
    Waiting,   // 灰色 ⚪
    Watching,  // 蓝色 ⏳
    Qualified, // 黄色 🎯
    Holding,   // 绿色 ✅
    Won,       // 绿色 🏆
    Lost,      // 红色 ❌
    Warning,   // 黄色 ⚠️
}

/// 窗口信息
#[derive(Debug, Clone)]
pub struct WindowInfoData {
    pub window_start: String, // 11:00 UTC
    pub seconds_left: i64,
}

/// 交易日志
#[derive(Debug, Clone)]
pub struct TradeLogData {
    pub is_paper: bool,
    pub action: String, // BUY/SELL
    pub token: String,
    pub side: String,
    pub price: f64,
    pub shares: f64,
    pub cost: f64,
    pub order_id: Option<String>,
}

/// 成交确认
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct FillLogData {
    pub token: String,
    pub side: String,
    pub filled: f64,
    pub total: f64,
    pub price: f64,
    pub order_id: String,
}

/// 止损日志
#[derive(Debug, Clone)]
pub struct StopLossLogData {
    pub token: String,
    pub side: String,
    pub shares: f64,
    pub price: f64,
    pub pnl: f64,
    pub pnl_pct: f64,
    pub is_market: bool,
}

/// 结算日志
#[derive(Debug, Clone)]
pub struct SettleLogData {
    pub token: String,
    pub side: String,
    pub won: bool,
    pub pnl: f64,
    pub pnl_pct: f64,
}

/// Redeem 日志
#[derive(Debug, Clone)]
pub struct RedeemLogData {
    pub positions: usize,
    pub redeemed: usize,
    pub value: f64,
}

/// WS 日志
#[derive(Debug, Clone)]
pub struct WsLogData {
    pub event_type: String, // delay/reconnect/connected
    pub detail: String,
}

/// 余额日志
#[derive(Debug, Clone)]
pub struct BalanceLogData {
    pub balance: f64,
    pub source: String, // cache/chain
}

/// 全局状态表格
static TOKEN_STATUSES: LazyLock<std::sync::RwLock<HashMap<String, TokenStatusRow>>> =
    LazyLock::new(|| {
        let mut map = HashMap::new();
        for token in &["BTC", "ETH", "SOL", "XRP"] {
            map.insert(
                token.to_string(),
                TokenStatusRow {
                    token: token.to_string(),
                    ..Default::default()
                },
            );
        }
        std::sync::RwLock::new(map)
    });

/// 全局窗口信息
static WINDOW_INFO: LazyLock<std::sync::RwLock<WindowInfoData>> = LazyLock::new(|| {
    std::sync::RwLock::new(WindowInfoData {
        window_start: "--:--".to_string(),
        seconds_left: 0,
    })
});

/// 全局 console channel sender
static CONSOLE_TX: LazyLock<std::sync::RwLock<Option<mpsc::UnboundedSender<ConsoleEvent>>>> =
    LazyLock::new(|| std::sync::RwLock::new(None));

/// 初始化 console 渲染器
pub fn init_console() -> mpsc::UnboundedReceiver<ConsoleEvent> {
    let (tx, rx) = mpsc::unbounded_channel();
    *CONSOLE_TX.write().unwrap() = Some(tx);
    rx
}

/// 发送 console 事件（全局函数，方便调用）
pub fn console_log(event: ConsoleEvent) {
    if let Some(tx) = CONSOLE_TX.read().unwrap().as_ref() {
        let _ = tx.send(event);
    }
}

/// 快捷方法：更新币种状态
pub fn update_token(row: TokenStatusRow) {
    console_log(ConsoleEvent::TokenStatus(row));
}

/// 快捷方法：更新窗口信息
pub fn update_window(window_start: &str, seconds_left: i64) {
    console_log(ConsoleEvent::WindowInfo(WindowInfoData {
        window_start: window_start.to_string(),
        seconds_left,
    }));
}

/// 快捷方法：交易日志
#[allow(dead_code)]
pub fn log_trade(data: TradeLogData) {
    console_log(ConsoleEvent::Trade(data));
}

/// 快捷方法：信息日志
pub fn log_info(msg: impl Into<String>) {
    console_log(ConsoleEvent::Info(msg.into()));
}

/// 快捷方法：警告日志
pub fn log_warning(msg: impl Into<String>) {
    console_log(ConsoleEvent::Warning(msg.into()));
}

/// 快捷方法：错误日志
pub fn log_error(msg: impl Into<String>) {
    console_log(ConsoleEvent::Error(msg.into()));
}

/// 启动 console 渲染任务
pub async fn start_console_renderer(mut rx: mpsc::UnboundedReceiver<ConsoleEvent>) {
    // 初始化表格
    print_table_header();

    // 上次去重用的日志
    let mut last_warn_msg = String::new();
    let mut last_warn_time: i64 = 0;

    // 表格刷新定时器
    let mut refresh_interval = tokio::time::interval(std::time::Duration::from_millis(200));

    loop {
        tokio::select! {
            // 处理事件
            Some(event) = rx.recv() => {
                match event {
                    ConsoleEvent::TokenStatus(row) => {
                        // 更新内存中的状态
                        if let Ok(mut statuses) = TOKEN_STATUSES.write() {
                            statuses.insert(row.token.clone(), row);
                        }
                        // 不立即刷新，等定时器
                    }
                    ConsoleEvent::WindowInfo(info) => {
                        if let Ok(mut w) = WINDOW_INFO.write() {
                            *w = info;
                        }
                    }
                    ConsoleEvent::ResetTable => {
                        reset_table();
                    }
                    ConsoleEvent::Trade(data) => {
                        print_log_line(&format_trade_log(&data));
                        let paper = if data.is_paper { " [模拟]" } else { "" };
                        crate::arb_strategy::telegram::send(format!(
                            "\u{1F4B0} 买入 {} {}\n价格: {:.0}¢\n金额: ${:.2}{}",
                            data.token, data.side, data.price * 100.0, data.cost, paper
                        ));
                    }
                    ConsoleEvent::Fill(data) => {
                        print_log_line(&format_fill_log(&data));
                    }
                    ConsoleEvent::StopLoss(data) => {
                        print_log_line(&format_stop_loss_log(&data));
                        let method = if data.is_market { "市价" } else { "限价" };
                        crate::arb_strategy::telegram::send(format!(
                            "\u{1F6D1} 止损 {} {}\n{}止损 {:.1}股 @ {:.0}¢ | 亏损 ${:.2} ({:.1}%)",
                            data.token, data.side, method, data.shares,
                            data.price * 100.0, data.pnl.abs(), data.pnl_pct.abs()
                        ));
                    }
                    ConsoleEvent::Settle(data) => {
                        print_log_line(&format_settle_log(&data));
                        if data.won {
                            crate::arb_strategy::telegram::send(format!(
                                "\u{1F3C6} 盈利 {} {}\n利润: +${:.2}",
                                data.token, data.side, data.pnl
                            ));
                        } else {
                            crate::arb_strategy::telegram::send(format!(
                                "\u{274C} 亏损 {} {}\n亏损: -${:.2}",
                                data.token, data.side, data.pnl.abs()
                            ));
                        }
                    }
                    ConsoleEvent::Redeem(data) => {
                        print_log_line(&format_redeem_log(&data));
                        if data.redeemed > 0 {
                            crate::arb_strategy::telegram::send(format!(
                                "\u{1F4B5} Redeem {}/{} 笔\n金额: ${:.2}",
                                data.redeemed, data.positions, data.value
                            ));
                        }
                    }
                    ConsoleEvent::WsEvent(data) => {
                        print_log_line(&format_ws_log(&data));
                    }
                    ConsoleEvent::Balance(data) => {
                        print_log_line(&format_balance_log(&data));
                    }
                    ConsoleEvent::Info(msg) => {
                        print_log_line(&format!("\x1b[37m[INFO]\x1b[0m {}", msg));
                    }
                    ConsoleEvent::Warning(msg) => {
                        // 去重：同一条警告 3 秒内不重复
                        let now = Utc::now().timestamp();
                        if msg != last_warn_msg || now - last_warn_time > 3 {
                            print_log_line(&format!("\x1b[33m[WARN]\x1b[0m {}", msg));
                            last_warn_msg = msg;
                            last_warn_time = now;
                        }
                    }
                    ConsoleEvent::Error(msg) => {
                        print_log_line(&format!("\x1b[31m[ERROR]\x1b[0m {}", msg));
                    }
                }
            }
            // 定时刷新表格
            _ = refresh_interval.tick() => {
                refresh_table();
            }
        }
    }
}

/// 打印表头（初始化时调用一次）
fn print_table_header() {
    if TABLE_INITIALIZED.load(Ordering::Relaxed) {
        return;
    }
    TABLE_INITIALIZED.store(true, Ordering::Relaxed);

    // 非 TTY 环境：只打印简单的启动信息
    if !*IS_TTY {
        println!("📊 趋势策略监控已启动 (非TTY模式，禁用表格刷新)");
        println!("─────────────────────────────── 日志 ───────────────────────────────");
        let _ = stdout().flush();
        return;
    }

    // TTY 环境：清屏并打印表格
    print!("\x1b[2J\x1b[H");

    println!(
        "\x1b[36m╔══════════════════════════════════════════════════════════════════════════════╗\x1b[0m"
    );
    println!(
        "\x1b[36m║\x1b[0m  \x1b[1;33m📊 趋势策略监控\x1b[0m                                                            \x1b[36m║\x1b[0m"
    );
    println!(
        "\x1b[36m╠══════╤══════╤═══════╤═════════╤═════════╤════════════╤════════╤═════════════╣\x1b[0m"
    );
    println!(
        "\x1b[36m║\x1b[0m\x1b[1m 币种 \x1b[0m\x1b[36m│\x1b[0m\x1b[1m 方向 \x1b[0m\x1b[36m│\x1b[0m\x1b[1m 价格  \x1b[0m\x1b[36m│\x1b[0m\x1b[1m 差距%   \x1b[0m\x1b[36m│\x1b[0m\x1b[1m 阈值%   \x1b[0m\x1b[36m│\x1b[0m\x1b[1m Chainlink  \x1b[0m\x1b[36m│\x1b[0m\x1b[1m 盈亏   \x1b[0m\x1b[36m│\x1b[0m\x1b[1m 状态        \x1b[0m\x1b[36m║\x1b[0m"
    );
    println!(
        "\x1b[36m╟──────┼──────┼───────┼─────────┼─────────┼────────────┼────────┼─────────────╢\x1b[0m"
    );

    // 4 行数据占位
    for _ in 0..4 {
        println!(
            "\x1b[36m║\x1b[0m      \x1b[36m│\x1b[0m      \x1b[36m│\x1b[0m       \x1b[36m│\x1b[0m         \x1b[36m│\x1b[0m         \x1b[36m│\x1b[0m            \x1b[36m│\x1b[0m        \x1b[36m│\x1b[0m             \x1b[36m║\x1b[0m"
        );
    }

    println!(
        "\x1b[36m╟──────┴──────┴───────┴─────────┴─────────┴────────────┴────────┴─────────────╢\x1b[0m"
    );
    println!(
        "\x1b[36m║\x1b[0m  窗口: --:-- UTC                                         剩余: --:--       \x1b[36m║\x1b[0m"
    );
    println!(
        "\x1b[36m╚══════════════════════════════════════════════════════════════════════════════╝\x1b[0m"
    );
    println!(); // 日志区开始
    println!("\x1b[90m─────────────────────────────── 日志 ───────────────────────────────\x1b[0m");

    let _ = stdout().flush();
}

/// 刷新表格数据区（覆盖更新）
fn refresh_table() {
    let now = Utc::now().timestamp_millis();
    let last = LAST_TABLE_REFRESH.load(Ordering::Relaxed);

    // 非 TTY 环境：每 15 秒输出一行简化状态
    if !*IS_TTY {
        if now - last < 15000 {
            return;
        }
        LAST_TABLE_REFRESH.store(now, Ordering::Relaxed);

        let statuses = match TOKEN_STATUSES.read() {
            Ok(s) => s.clone(),
            Err(_) => return,
        };

        let window = match WINDOW_INFO.read() {
            Ok(w) => w.clone(),
            Err(_) => return,
        };

        // 简化输出：一行显示所有币种状态
        let mut parts = Vec::new();
        for token in &["BTC", "ETH", "SOL", "XRP"] {
            if let Some(s) = statuses.get(*token) {
                let gap_pct = s.gap * 100.0;
                let thresh_pct = s.threshold * 100.0;
                let icon = match s.status_type {
                    StatusType::Qualified => "🎯",
                    StatusType::Holding => "✅",
                    StatusType::Won => "🏆",
                    StatusType::Lost => "❌",
                    StatusType::Warning => "⚠️",
                    StatusType::Watching => "⏳",
                    _ => "⚪",
                };
                parts.push(format!(
                    "{}{}:{:.2}%/{:.2}%",
                    icon, token, gap_pct, thresh_pct
                ));
            }
        }

        let mins = window.seconds_left / 60;
        let secs = window.seconds_left % 60;
        let status_line = format!("📊 {} | 剩余 {:02}:{:02}", parts.join(" "), mins, secs);
        println!("{}", status_line);
        let _ = stdout().flush();

        // 同时写入日志文件
        write_to_log_file(&status_line);
        return;
    }

    // 200ms 节流
    if now - last < 180 {
        return;
    }
    LAST_TABLE_REFRESH.store(now, Ordering::Relaxed);

    let statuses = match TOKEN_STATUSES.read() {
        Ok(s) => s.clone(),
        Err(_) => return,
    };

    let window = match WINDOW_INFO.read() {
        Ok(w) => w.clone(),
        Err(_) => return,
    };

    // 保存光标位置
    print!("\x1b[s");

    // 移动到表格数据区（从顶部第 6 行开始，即表头后）
    print!("\x1b[6;1H");

    // 按固定顺序输出 4 行
    for token in &["BTC", "ETH", "SOL", "XRP"] {
        let s = statuses.get(*token).cloned().unwrap_or_default();

        // 格式化各列
        let side_str = if s.side.is_empty() {
            "-".to_string()
        } else {
            s.side.clone()
        };
        let price_str = if s.price > 0.0 {
            format!("{:.0}¢", s.price * 100.0)
        } else {
            "-".to_string()
        };
        let gap_str = if s.gap > 0.0 {
            format!("{:.3}%", s.gap * 100.0)
        } else {
            "-".to_string()
        };
        let thresh_str = if s.threshold > 0.0 {
            format!("{:.3}%", s.threshold * 100.0)
        } else {
            "-".to_string()
        };
        let chainlink_str = if s.chainlink > 0.0 {
            if s.chainlink > 1000.0 {
                format!("${:.0}", s.chainlink)
            } else if s.chainlink > 10.0 {
                format!("${:.2}", s.chainlink)
            } else {
                format!("${:.3}", s.chainlink)
            }
        } else {
            "-".to_string()
        };

        // 盈亏列
        let pnl_str = match s.pnl {
            Some(pnl) if pnl > 0.0 => format!("\x1b[32m+${:.1}\x1b[0m", pnl),
            Some(pnl) if pnl < 0.0 => format!("\x1b[31m-${:.1}\x1b[0m", pnl.abs()),
            Some(_) => "$0".to_string(),
            None => "-".to_string(),
        };

        // 状态颜色
        let status_colored = match s.status_type {
            StatusType::Qualified => format!("\x1b[33m🎯{}\x1b[0m", truncate(&s.status, 9)),
            StatusType::Holding => format!("\x1b[32m✅{}\x1b[0m", truncate(&s.status, 9)),
            StatusType::Won => format!("\x1b[32m🏆{}\x1b[0m", truncate(&s.status, 9)),
            StatusType::Lost => format!("\x1b[31m❌{}\x1b[0m", truncate(&s.status, 9)),
            StatusType::Warning => format!("\x1b[33m⚠️{}\x1b[0m", truncate(&s.status, 9)),
            StatusType::Watching => format!("\x1b[34m⏳{}\x1b[0m", truncate(&s.status, 9)),
            StatusType::Waiting => format!("\x1b[90m⚪{}\x1b[0m", truncate(&s.status, 9)),
            StatusType::None => format!("\x1b[90m  {}\x1b[0m", truncate(&s.status, 9)),
        };

        // 清除当前行并打印
        print!(
            "\x1b[K\x1b[36m║\x1b[0m {:4} \x1b[36m│\x1b[0m {:4} \x1b[36m│\x1b[0m {:5} \x1b[36m│\x1b[0m {:7} \x1b[36m│\x1b[0m {:7} \x1b[36m│\x1b[0m {:10} \x1b[36m│\x1b[0m {:6} \x1b[36m│\x1b[0m {:11} \x1b[36m║\x1b[0m\n",
            token, side_str, price_str, gap_str, thresh_str, chainlink_str, pnl_str, status_colored
        );
    }

    // 打印窗口信息行
    print!(
        "\x1b[K\x1b[36m╟──────┴──────┴───────┴─────────┴─────────┴────────────┴────────┴─────────────╢\x1b[0m\n"
    );

    let mins = window.seconds_left / 60;
    let secs = window.seconds_left % 60;
    let time_str = format!("{:02}:{:02}", mins, secs);
    let time_colored = if window.seconds_left <= 60 {
        format!("\x1b[31m{}\x1b[0m", time_str) // 红色：最后一分钟
    } else if window.seconds_left <= 300 {
        format!("\x1b[33m{}\x1b[0m", time_str) // 黄色：最后5分钟（触发窗口）
    } else {
        time_str
    };

    print!(
        "\x1b[K\x1b[36m║\x1b[0m  窗口: {} UTC                                         剩余: {:>5}       \x1b[36m║\x1b[0m\n",
        window.window_start, time_colored
    );
    print!(
        "\x1b[K\x1b[36m╚══════════════════════════════════════════════════════════════════════════════╝\x1b[0m\n"
    );

    // 恢复光标位置
    print!("\x1b[u");
    let _ = stdout().flush();
}

/// 重置表格（窗口切换时）
fn reset_table() {
    if let Ok(mut statuses) = TOKEN_STATUSES.write() {
        for s in statuses.values_mut() {
            *s = TokenStatusRow {
                token: s.token.clone(),
                ..Default::default()
            };
        }
    }
}

/// 打印日志行（在表格下方）
fn print_log_line(msg: &str) {
    let now = Utc::now();
    let time_str = now.format("%H:%M:%S").to_string();

    // 直接在当前位置输出（光标已在表格下方的日志区）
    println!("\x1b[90m{}\x1b[0m {}", time_str, msg);
    let _ = stdout().flush();

    // 同时写入日志文件
    write_to_log_file(msg);
}

/// 格式化交易日志
fn format_trade_log(data: &TradeLogData) -> String {
    let icon = if data.is_paper { "🎭" } else { "💰" };
    let action_color = if data.action == "BUY" {
        "\x1b[32m"
    } else {
        "\x1b[33m"
    };
    format!(
        "{} {}{}[{}]\x1b[0m {} {} @ {:.0}¢ | {:.2}股 ${:.2}{}",
        icon,
        action_color,
        data.action,
        if data.is_paper { "模拟" } else { "真实" },
        data.token,
        data.side,
        data.price * 100.0,
        data.shares,
        data.cost,
        data.order_id
            .as_ref()
            .map(|id| format!(" id={}", &id[..8.min(id.len())]))
            .unwrap_or_default()
    )
}

/// 格式化成交日志
fn format_fill_log(data: &FillLogData) -> String {
    let fill_pct = data.filled / data.total * 100.0;
    let color = if fill_pct >= 99.0 {
        "\x1b[32m"
    } else {
        "\x1b[33m"
    };
    format!(
        "{}✅[FILL]\x1b[0m {} {} {:.1}/{:.1}股 ({:.0}%) @ {:.0}¢",
        color,
        data.token,
        data.side,
        data.filled,
        data.total,
        fill_pct,
        data.price * 100.0
    )
}

/// 格式化止损日志
fn format_stop_loss_log(data: &StopLossLogData) -> String {
    let method = if data.is_market { "市价" } else { "限价" };
    format!(
        "\x1b[31m🛑[STOP]\x1b[0m {} {} {}止损 {:.1}股 @ {:.0}¢ | 亏损 ${:.2} ({:.1}%)",
        data.token,
        data.side,
        method,
        data.shares,
        data.price * 100.0,
        data.pnl.abs(),
        data.pnl_pct.abs()
    )
}

/// 格式化结算日志
fn format_settle_log(data: &SettleLogData) -> String {
    if data.won {
        format!(
            "\x1b[32m🏆[WIN]\x1b[0m {} {} 结算获胜! 利润 ${:.2} ({:.1}%)",
            data.token, data.side, data.pnl, data.pnl_pct
        )
    } else {
        format!(
            "\x1b[31m💔[LOSE]\x1b[0m {} {} 结算失败 | 亏损 ${:.2} ({:.1}%)",
            data.token,
            data.side,
            data.pnl.abs(),
            data.pnl_pct.abs()
        )
    }
}

/// 格式化 Redeem 日志
fn format_redeem_log(data: &RedeemLogData) -> String {
    if data.redeemed > 0 {
        format!(
            "\x1b[32m💵[REDEEM]\x1b[0m 成功 {}/{} 笔，价值 ${:.2}",
            data.redeemed, data.positions, data.value
        )
    } else if data.positions > 0 {
        format!(
            "\x1b[33m⏳[REDEEM]\x1b[0m {} 个仓位待 redeem",
            data.positions
        )
    } else {
        "\x1b[90m[REDEEM]\x1b[0m 无可 redeem 仓位".to_string()
    }
}

/// 格式化 WS 日志
fn format_ws_log(data: &WsLogData) -> String {
    let color = match data.event_type.as_str() {
        "connected" => "\x1b[32m",
        "reconnect" => "\x1b[33m",
        "delay" => "\x1b[33m",
        _ => "\x1b[90m",
    };
    format!("{}[WS]\x1b[0m {} {}", color, data.event_type, data.detail)
}

/// 格式化余额日志
fn format_balance_log(data: &BalanceLogData) -> String {
    format!(
        "\x1b[90m[BAL]\x1b[0m pUSD ${:.2} ({})",
        data.balance, data.source
    )
}

/// 截断字符串
fn truncate(s: &str, max_len: usize) -> String {
    if s.chars().count() <= max_len {
        format!("{:width$}", s, width = max_len)
    } else {
        s.chars().take(max_len).collect()
    }
}
