//! Optional OnchainOS Polymarket plugin execution backend.
//!
//! The SDK remains the default order path. Set `POLYBOT_ORDER_EXECUTOR=onchainos`
//! to submit orders through `polymarket-plugin` while keeping the rest of the
//! strategy and UI code on the existing PolyBot order/result types.

use polymarket_client_sdk_v2::clob::types::response::PostOrderResponse;
use polymarket_client_sdk_v2::clob::types::{OrderStatusType, Side};
use polymarket_client_sdk_v2::types::{B256, Decimal};
use serde_json::Value;
use std::process::Command;
use std::str::FromStr;
use std::time::{SystemTime, UNIX_EPOCH};

const DEFAULT_PLUGIN_BIN: &str = "polymarket-plugin";
const DEFAULT_LIMIT_ORDER_EXPIRY_MINUTES: i64 = 15;

pub fn enabled() -> bool {
    std::env::var("POLYBOT_ORDER_EXECUTOR")
        .ok()
        .map(|raw| {
            matches!(
                raw.trim().to_ascii_lowercase().as_str(),
                "onchainos" | "onchainos-plugin" | "onchainos_plugin" | "polymarket-plugin"
            )
        })
        .unwrap_or(false)
}

pub fn dry_run_enabled() -> bool {
    std::env::var("POLYBOT_ONCHAINOS_DRY_RUN")
        .ok()
        .map(|raw| {
            matches!(
                raw.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(false)
}

pub fn mode_label() -> &'static str {
    if enabled() { "onchainos" } else { "sdk" }
}

fn plugin_bin() -> String {
    std::env::var("POLYBOT_ONCHAINOS_PLUGIN_BIN")
        .ok()
        .map(|raw| raw.trim().to_owned())
        .filter(|raw| !raw.is_empty())
        .unwrap_or_else(|| DEFAULT_PLUGIN_BIN.to_owned())
}

fn strategy_id() -> Option<String> {
    std::env::var("POLYBOT_ONCHAINOS_STRATEGY_ID")
        .ok()
        .map(|raw| raw.trim().to_owned())
        .filter(|raw| !raw.is_empty())
}

fn decimal_arg(value: Decimal) -> String {
    value.normalize().to_string()
}

fn expiry_timestamp(expiry_minutes: Option<i64>) -> Result<u64, String> {
    let minutes = expiry_minutes
        .unwrap_or(DEFAULT_LIMIT_ORDER_EXPIRY_MINUTES)
        .max(1);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| format!("系统时间异常: {e}"))?
        .as_secs();
    Ok(now + 90 + minutes as u64 * 60)
}

fn push_common_args(args: &mut Vec<String>, token_id: &str, outcome: &str) {
    args.extend([
        "--token-id".to_owned(),
        token_id.to_owned(),
        "--outcome".to_owned(),
        outcome.to_owned(),
    ]);
    if let Some(strategy_id) = strategy_id() {
        args.extend(["--strategy-id".to_owned(), strategy_id]);
    }
    if dry_run_enabled() {
        args.push("--dry-run".to_owned());
    }
}

fn extract_json(stdout: &str) -> Result<Value, String> {
    let trimmed = stdout.trim();
    if trimmed.is_empty() {
        return Err("polymarket-plugin 未返回 JSON 输出".to_owned());
    }

    serde_json::from_str::<Value>(trimmed)
        .or_else(|_| {
            trimmed
                .find('{')
                .and_then(|idx| serde_json::from_str::<Value>(&trimmed[idx..]).ok())
                .ok_or_else(|| serde_json::Error::io(std::io::Error::other("no json object")))
        })
        .map_err(|e| format!("解析 polymarket-plugin 输出失败: {e}; stdout={trimmed}"))
}

fn run_plugin(args: Vec<String>) -> Result<Value, String> {
    let output = Command::new(plugin_bin())
        .args(&args)
        .output()
        .map_err(|e| format!("启动 polymarket-plugin 失败: {e}"))?;

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    if !output.status.success() {
        return Err(format!(
            "polymarket-plugin 执行失败 (status={}): {}\n{}",
            output.status,
            stderr.trim(),
            stdout.trim()
        ));
    }

    let json = extract_json(&stdout)?;
    if json.get("ok").and_then(Value::as_bool) == Some(false) {
        let error = json
            .get("error")
            .and_then(Value::as_str)
            .or_else(|| json.pointer("/data/error").and_then(Value::as_str))
            .unwrap_or("unknown error");
        return Err(format!("polymarket-plugin 返回失败: {error}"));
    }
    if json.get("dry_run").and_then(Value::as_bool) == Some(true) {
        return Err(format!(
            "OnchainOS dry-run 成功，未提交真实订单: {}",
            json.get("data").cloned().unwrap_or(Value::Null)
        ));
    }
    Ok(json)
}

fn status_from_data(data: &Value) -> OrderStatusType {
    let raw = data.get("status").and_then(Value::as_str).unwrap_or("live");
    match raw.to_ascii_lowercase().as_str() {
        "live" => OrderStatusType::Live,
        "matched" => OrderStatusType::Matched,
        "canceled" | "cancelled" => OrderStatusType::Canceled,
        "delayed" => OrderStatusType::Delayed,
        "unmatched" => OrderStatusType::Unmatched,
        other => OrderStatusType::Unknown(other.to_owned()),
    }
}

fn decimal_from_data(data: &Value, keys: &[&str]) -> Decimal {
    for key in keys {
        if let Some(value) = data.get(*key) {
            let raw = match value {
                Value::String(s) => s.clone(),
                Value::Number(n) => n.to_string(),
                _ => continue,
            };
            if let Ok(decimal) = Decimal::from_str(&raw) {
                return decimal;
            }
        }
    }
    Decimal::ZERO
}

fn tx_hashes_from_data(data: &Value) -> Vec<B256> {
    data.get("tx_hashes")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .filter_map(|raw| {
            let normalized = if raw.starts_with("0x") || raw.starts_with("0X") {
                raw.to_owned()
            } else {
                format!("0x{raw}")
            };
            B256::from_str(&normalized).ok()
        })
        .collect()
}

fn response_from_plugin(json: Value, side: Side) -> Result<PostOrderResponse, String> {
    let data = json
        .get("data")
        .ok_or_else(|| format!("polymarket-plugin 响应缺少 data: {json}"))?;
    let order_id = data
        .get("order_id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or_else(|| format!("polymarket-plugin 响应缺少 order_id: {json}"))?;

    let (making_amount, taking_amount) = match side {
        Side::Buy => (
            decimal_from_data(data, &["usdc_amount", "making_amount", "makingAmount"]),
            decimal_from_data(data, &["shares", "taking_amount", "takingAmount"]),
        ),
        Side::Sell => (
            decimal_from_data(data, &["shares", "making_amount", "makingAmount"]),
            decimal_from_data(data, &["usdc_out", "taking_amount", "takingAmount"]),
        ),
        _ => (Decimal::ZERO, Decimal::ZERO),
    };

    Ok(PostOrderResponse::builder()
        .making_amount(making_amount)
        .taking_amount(taking_amount)
        .order_id(order_id.to_owned())
        .status(status_from_data(data))
        .success(true)
        .transaction_hashes(tx_hashes_from_data(data))
        .build())
}

pub async fn submit_market_order(
    token_id: &str,
    side: Side,
    amount: Decimal,
    worst_price: Option<Decimal>,
) -> Result<PostOrderResponse, String> {
    let mut args = match side {
        Side::Buy => vec![
            "buy".to_owned(),
            "--amount".to_owned(),
            decimal_arg(amount),
            "--order-type".to_owned(),
            "FAK".to_owned(),
        ],
        Side::Sell => vec![
            "sell".to_owned(),
            "--shares".to_owned(),
            decimal_arg(amount),
            "--order-type".to_owned(),
            "FAK".to_owned(),
        ],
        _ => return Err(format!("OnchainOS 不支持的订单方向: {side:?}")),
    };
    if let Some(price) = worst_price {
        args.extend(["--price".to_owned(), decimal_arg(price)]);
    }
    push_common_args(&mut args, token_id, "yes");
    let json = run_plugin(args)?;
    response_from_plugin(json, side)
}

pub async fn submit_limit_order_with_expiry(
    token_id: &str,
    side: Side,
    price: Decimal,
    size: Decimal,
    expiry_minutes: Option<i64>,
) -> Result<PostOrderResponse, String> {
    let expires = expiry_timestamp(expiry_minutes)?;
    let mut args = match side {
        Side::Buy => vec![
            "buy".to_owned(),
            "--amount".to_owned(),
            decimal_arg(price * size),
        ],
        Side::Sell => vec!["sell".to_owned(), "--shares".to_owned(), decimal_arg(size)],
        _ => return Err(format!("OnchainOS 不支持的订单方向: {side:?}")),
    };
    args.extend([
        "--price".to_owned(),
        decimal_arg(price),
        "--order-type".to_owned(),
        "GTD".to_owned(),
        "--expires".to_owned(),
        expires.to_string(),
    ]);
    push_common_args(&mut args, token_id, "yes");
    let json = run_plugin(args)?;
    response_from_plugin(json, side)
}

pub async fn cancel_order_by_id(order_id: &str) -> Result<bool, String> {
    let json = run_plugin(vec![
        "cancel".to_owned(),
        "--order-id".to_owned(),
        order_id.to_owned(),
    ])?;
    let canceled = json
        .pointer("/data/canceled")
        .and_then(Value::as_array)
        .map(|items| items.iter().any(|item| item.as_str() == Some(order_id)))
        .unwrap_or(false);
    Ok(canceled)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_buy_plugin_response() {
        let response = response_from_plugin(
            json!({
                "ok": true,
                "data": {
                    "order_id": "0xabc",
                    "status": "matched",
                    "usdc_amount": 1.23,
                    "shares": 4.56,
                    "tx_hashes": []
                }
            }),
            Side::Buy,
        )
        .unwrap();

        assert_eq!(response.order_id, "0xabc");
        assert_eq!(response.status, OrderStatusType::Matched);
        assert_eq!(response.making_amount, Decimal::from_str("1.23").unwrap());
        assert_eq!(response.taking_amount, Decimal::from_str("4.56").unwrap());
    }

    #[test]
    fn parses_sell_plugin_response() {
        let response = response_from_plugin(
            json!({
                "ok": true,
                "data": {
                    "order_id": "0xdef",
                    "status": "LIVE",
                    "shares": "7.00",
                    "usdc_out": "6.51"
                }
            }),
            Side::Sell,
        )
        .unwrap();

        assert_eq!(response.order_id, "0xdef");
        assert_eq!(response.status, OrderStatusType::Live);
        assert_eq!(response.making_amount, Decimal::from_str("7.00").unwrap());
        assert_eq!(response.taking_amount, Decimal::from_str("6.51").unwrap());
    }
}
