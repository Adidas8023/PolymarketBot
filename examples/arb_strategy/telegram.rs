//! Telegram 推送通知模块
//!
//! 提供 fire-and-forget 的 Telegram Bot API 消息推送。
//! 全局状态通过 `update_config` 写入，`send` 读取后异步发送。

use std::sync::LazyLock;
use std::sync::RwLock;

/// Telegram 推送状态
struct TelegramState {
    enabled: bool,
    bot_token: String,
    chat_id: String,
}

/// 全局 Telegram 状态
static TELEGRAM: LazyLock<RwLock<TelegramState>> = LazyLock::new(|| {
    RwLock::new(TelegramState {
        enabled: false,
        bot_token: String::new(),
        chat_id: String::new(),
    })
});

fn safe_reqwest_error(e: &reqwest::Error) -> &'static str {
    if e.is_timeout() {
        "request timed out"
    } else if e.is_connect() {
        "connection failed"
    } else if e.is_status() {
        "upstream returned an error status"
    } else if e.is_request() {
        "request could not be built"
    } else {
        "request failed"
    }
}

/// 更新全局 Telegram 配置
pub fn update_config(enabled: bool, bot_token: String, chat_id: String) {
    if let Ok(mut state) = TELEGRAM.write() {
        state.enabled = enabled;
        state.bot_token = bot_token;
        state.chat_id = chat_id;
    }
}

/// Fire-and-forget 发送 Telegram 消息
///
/// 读取全局状态，如果已启用且 token/chat_id 非空，则 spawn 异步任务发送。
/// 静默忽略所有错误（仅 eprintln）。
pub fn send(msg: String) {
    let (enabled, bot_token, chat_id) = {
        let state = match TELEGRAM.read() {
            Ok(s) => s,
            Err(_) => return,
        };
        (
            state.enabled,
            state.bot_token.clone(),
            state.chat_id.clone(),
        )
    };

    if !enabled || bot_token.is_empty() || chat_id.is_empty() {
        return;
    }

    tokio::spawn(async move {
        let url = format!("https://api.telegram.org/bot{}/sendMessage", bot_token);
        let body = serde_json::json!({
            "chat_id": chat_id,
            "text": msg,
            "parse_mode": "HTML"
        });
        let (proxy_enabled, proxy_url) = crate::arb_strategy::clob_client::get_proxy_status().await;
        let client = if proxy_enabled && !proxy_url.is_empty() {
            reqwest::Client::builder()
                .proxy(
                    reqwest::Proxy::all(&proxy_url)
                        .unwrap_or_else(|_| reqwest::Proxy::all("http://127.0.0.1:1080").unwrap()),
                )
                .build()
                .unwrap_or_else(|_| reqwest::Client::new())
        } else {
            reqwest::Client::new()
        };
        if let Err(e) = client.post(&url).json(&body).send().await {
            eprintln!("[Telegram] 发送失败: {}", safe_reqwest_error(&e));
        }
    });
}

/// 发送测试消息（同步等待结果，用于 API 测试端点）
pub async fn send_test(bot_token: &str, chat_id: &str) -> Result<(), String> {
    let url = format!("https://api.telegram.org/bot{}/sendMessage", bot_token);
    let body = serde_json::json!({
        "chat_id": chat_id,
        "text": "✅ Polymarket 机器人 Telegram 通知测试成功！",
        "parse_mode": "HTML"
    });
    let (proxy_enabled, proxy_url) = crate::arb_strategy::clob_client::get_proxy_status().await;
    let client = if proxy_enabled && !proxy_url.is_empty() {
        reqwest::Client::builder()
            .proxy(reqwest::Proxy::all(&proxy_url).map_err(|e| format!("代理配置错误: {}", e))?)
            .build()
            .map_err(|e| format!("创建代理客户端失败: {}", e))?
    } else {
        reqwest::Client::new()
    };
    let resp = client
        .post(&url)
        .json(&body)
        .send()
        .await
        .map_err(|e| format!("请求失败: {}", safe_reqwest_error(&e)))?;

    if resp.status().is_success() {
        Ok(())
    } else {
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        Err(format!("Telegram API 返回 {}: {}", status, text))
    }
}
