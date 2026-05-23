//! CLOB 客户端管理模块
//!
//! 🚀 性能优化：
//! - 缓存已认证的 Builder Client，避免每次 API 调用都重新 L2 认证（节省 200-500ms/次）
//! - 缓存 Signer，避免重复创建
//! - 缓存环境变量凭证
//! - pUSD 余额缓存（60 秒 TTL）

use alloy::primitives::U256;
use alloy::signers::Signer as AlloySigner;
use alloy::signers::local::{LocalSigner, PrivateKeySigner};
use chrono::{TimeDelta, Utc};
use polymarket_client_sdk_v2::auth::Credentials;
use polymarket_client_sdk_v2::auth::Normal;
use polymarket_client_sdk_v2::auth::state::Authenticated;
use polymarket_client_sdk_v2::clob::types::request::BalanceAllowanceRequest;
use polymarket_client_sdk_v2::clob::types::response::PostOrderResponse;
use polymarket_client_sdk_v2::clob::types::{
    Amount, AssetType, OrderStatusType, OrderType, Side, SignatureType,
};
use polymarket_client_sdk_v2::clob::utilities::adjust_market_buy_amount;
use polymarket_client_sdk_v2::clob::{Client as ClobClient, Config as ClobConfig};
use polymarket_client_sdk_v2::types::{Address, B256, Decimal};
use polymarket_client_sdk_v2::{POLYGON, contract_config, derive_proxy_wallet, derive_safe_wallet};
use std::str::FromStr;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::RwLock;

/// CLOB V2 is live on the production CLOB host after the April 28, 2026 cutover.
/// POLYMARKET_CLOB_HOST can point at a test host if Polymarket opens one again.
const DEFAULT_CLOB_HOST: &str = "https://clob.polymarket.com";

/// 已认证的 v2 CLOB Client 类型别名
pub type TradingClient = ClobClient<Authenticated<Normal>>;

/// 默认限价单过期时间（分钟）
const DEFAULT_LIMIT_ORDER_EXPIRY_MINUTES: i64 = 15;
const MARKET_BUY_MAKER_SCALE: u32 = 2;

/// 缓存的认证凭证（字符串形式）
struct CachedCredentials {
    private_key: String,
}

/// 全局缓存的凭证
static CACHED_CREDS: LazyLock<Arc<RwLock<Option<CachedCredentials>>>> =
    LazyLock::new(|| Arc::new(RwLock::new(None)));

/// 是否已完成首次认证的标记
static FIRST_AUTH_DONE: LazyLock<Arc<RwLock<bool>>> =
    LazyLock::new(|| Arc::new(RwLock::new(false)));

/// 🔧 pUSD 余额缓存
struct UsdcBalanceCache {
    balance: f64,
    last_sync: i64, // 上次同步时间戳
}

static USDC_BALANCE_CACHE: LazyLock<Arc<RwLock<Option<UsdcBalanceCache>>>> =
    LazyLock::new(|| Arc::new(RwLock::new(None)));

/// 缓存有效期（秒）- 10 秒内不重复同步（降低延迟，原 60 秒对高频场景太长）
const USDC_CACHE_TTL_SECS: i64 = 10;

/// 将 token_id 字符串解析为 U256
///
/// 支持十进制数字字符串（Polymarket token_id 格式）
fn parse_token_id(token_id: &str) -> Result<U256, String> {
    U256::from_str(token_id).map_err(|e| format!("无效的 token_id '{}': {}", token_id, e))
}

/// 🚀 缓存已认证的 v2 CLOB Client（避免每次 API 调用重新 L2 认证）
static CACHED_BUILDER_CLIENT: LazyLock<RwLock<Option<TradingClient>>> =
    LazyLock::new(|| RwLock::new(None));

/// 🚀 缓存 Signer（避免每次从私钥重建）
static CACHED_SIGNER: LazyLock<RwLock<Option<PrivateKeySigner>>> =
    LazyLock::new(|| RwLock::new(None));

// ==================== 代理控制 ====================

/// 代理开关（全局）
static PROXY_ENABLED: AtomicBool = AtomicBool::new(false);

/// 代理 URL 存储（优先于环境变量）
static PROXY_URL_STORE: LazyLock<RwLock<String>> = LazyLock::new(|| RwLock::new(String::new()));

/// 代理配置文件路径
const PROXY_CONFIG_PATH: &str = "examples/arb_strategy/data/proxy.json";
const PROCESS_PROXY_ENV_KEYS: [&str; 3] = ["HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"];
static ORIGINAL_PROXY_ENV: LazyLock<Mutex<Option<Vec<(&'static str, Option<String>)>>>> =
    LazyLock::new(|| Mutex::new(None));

fn apply_process_proxy_env(enabled: bool, url: &str) {
    let mut original_env = ORIGINAL_PROXY_ENV
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if original_env.is_none() {
        *original_env = Some(
            PROCESS_PROXY_ENV_KEYS
                .iter()
                .map(|key| (*key, std::env::var(key).ok()))
                .collect(),
        );
    }

    // reqwest honors these at client-build time. WebSocket is guarded separately because
    // the upstream SDK does not expose a proxy connector for tokio-tungstenite.
    unsafe {
        if enabled && !url.trim().is_empty() {
            for key in PROCESS_PROXY_ENV_KEYS {
                std::env::set_var(key, url);
            }
        } else {
            if let Some(original) = original_env.as_ref() {
                for (key, value) in original {
                    match value {
                        Some(value) => std::env::set_var(key, value),
                        None => std::env::remove_var(key),
                    }
                }
            }
        }
    }
}

/// 初始化代理设置（启动时调用）
pub fn init_proxy() {
    // 尝试从文件加载
    if let Ok(content) = std::fs::read_to_string(PROXY_CONFIG_PATH) {
        if let Ok(val) = serde_json::from_str::<serde_json::Value>(&content) {
            let enabled = val
                .get("enabled")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let url = val
                .get("url")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            PROXY_ENABLED.store(enabled, Ordering::Relaxed);
            if let Ok(mut store) = PROXY_URL_STORE.try_write() {
                *store = url.clone();
            }
            apply_process_proxy_env(enabled, &url);
            println!(
                "🌐 代理配置已加载: enabled={}, url={}",
                enabled,
                if url.is_empty() { "(空)" } else { &url }
            );
            return;
        }
    }

    // 无文件时，从环境变量初始化
    if let Ok(url) = std::env::var("PROXY_URL") {
        if !url.is_empty() {
            PROXY_ENABLED.store(true, Ordering::Relaxed);
            if let Ok(mut store) = PROXY_URL_STORE.try_write() {
                *store = url.clone();
            }
            apply_process_proxy_env(true, &url);
            println!("🌐 代理从环境变量加载: {}", url);
        }
    }
}

/// 设置代理（切换时清除缓存客户端，强制重建连接）
pub async fn set_proxy(enabled: bool, url: String) {
    PROXY_ENABLED.store(enabled, Ordering::Relaxed);
    {
        let mut store = PROXY_URL_STORE.write().await;
        *store = url.clone();
    }
    apply_process_proxy_env(enabled, &url);
    // 清除缓存的 Builder Client，下次调用时用新配置重建
    {
        let mut cache = CACHED_BUILDER_CLIENT.write().await;
        *cache = None;
    }
    {
        let mut flag = FIRST_AUTH_DONE.write().await;
        *flag = false;
    }
    // 持久化
    let json = serde_json::json!({ "enabled": enabled, "url": url });
    crate::arb_strategy::config::ensure_data_dir();
    if let Err(e) = std::fs::write(
        PROXY_CONFIG_PATH,
        serde_json::to_string_pretty(&json).unwrap_or_default(),
    ) {
        eprintln!("⚠️ 保存代理配置失败: {}", e);
    }
    println!(
        "🌐 代理已更新: enabled={}, url={}",
        enabled,
        if url.is_empty() { "(空)" } else { &url }
    );
}

/// 获取当前代理状态
pub async fn get_proxy_status() -> (bool, String) {
    let enabled = PROXY_ENABLED.load(Ordering::Relaxed);
    let url = PROXY_URL_STORE.read().await.clone();
    (enabled, url)
}

pub fn order_executor_label() -> &'static str {
    crate::arb_strategy::onchainos_executor::mode_label()
}

pub async fn runtime_proxy_enabled() -> Option<String> {
    let (enabled, url) = get_proxy_status().await;
    if enabled && !url.trim().is_empty() {
        Some(url)
    } else {
        None
    }
}

/// 获取或初始化凭证（缓存环境变量）
async fn get_credentials() -> Result<CachedCredentials, String> {
    // 先尝试读取缓存
    {
        let cache = CACHED_CREDS.read().await;
        if let Some(cached) = cache.as_ref() {
            return Ok(CachedCredentials {
                private_key: cached.private_key.clone(),
            });
        }
    }

    // 缓存为空，需要初始化
    let mut cache = CACHED_CREDS.write().await;

    // 双重检查
    if let Some(cached) = cache.as_ref() {
        return Ok(CachedCredentials {
            private_key: cached.private_key.clone(),
        });
    }

    // 读取环境变量
    let private_key = std::env::var("PRIVATE_KEY").map_err(|_| "未设置 PRIVATE_KEY 环境变量")?;

    let creds = CachedCredentials {
        private_key: private_key.clone(),
    };

    // 缓存
    *cache = Some(CachedCredentials { private_key });

    println!("✅ CLOB 私钥配置已缓存");

    Ok(creds)
}

/// 获取或创建缓存的 Signer
async fn get_cached_signer() -> Result<PrivateKeySigner, String> {
    // 尝试读缓存
    {
        let cache = CACHED_SIGNER.read().await;
        if let Some(ref signer) = *cache {
            return Ok(signer.clone());
        }
    }
    // 初始化
    let mut cache = CACHED_SIGNER.write().await;
    if let Some(ref signer) = *cache {
        return Ok(signer.clone());
    }
    let creds = get_credentials().await?;
    let signer: PrivateKeySigner = LocalSigner::from_str(&creds.private_key)
        .map_err(|e| format!("无效的私钥: {}", e))?
        .with_chain_id(Some(POLYGON));
    let result = signer.clone();
    *cache = Some(signer);
    Ok(result)
}

fn parse_signature_type(value: &str) -> Result<SignatureType, String> {
    match value.trim().to_ascii_lowercase().as_str() {
        "0" | "eoa" => Ok(SignatureType::Eoa),
        "1" | "proxy" | "poly_proxy" | "poly-proxy" => Ok(SignatureType::Proxy),
        "2" | "gnosis" | "gnosis_safe" | "gnosis-safe" => Ok(SignatureType::GnosisSafe),
        "3" | "poly1271" | "poly_1271" | "poly-1271" => Ok(SignatureType::Poly1271),
        other => Err(format!("无效的签名类型: {other}")),
    }
}

pub fn configured_clob_host() -> String {
    std::env::var("POLYMARKET_CLOB_HOST")
        .ok()
        .map(|raw| raw.trim().to_owned())
        .filter(|raw| !raw.is_empty())
        .unwrap_or_else(|| DEFAULT_CLOB_HOST.to_string())
}

fn configured_auth_options() -> Result<(Option<Address>, SignatureType), String> {
    let funder = std::env::var("DEPOSIT_WALLET_ADDRESS")
        .or_else(|_| std::env::var("FUNDER_ADDRESS"))
        .ok()
        .map(|raw| raw.trim().to_owned())
        .filter(|raw| !raw.is_empty())
        .map(|raw| {
            raw.parse::<Address>()
                .map_err(|e| format!("无效的 funder/deposit wallet 地址: {e}"))
        })
        .transpose()?;

    let signature_type = std::env::var("POLYMARKET_SIGNATURE_TYPE")
        .or_else(|_| std::env::var("SIGNATURE_TYPE"))
        .ok()
        .map(|raw| parse_signature_type(&raw))
        .transpose()?
        .unwrap_or_else(|| {
            if funder.is_some() {
                SignatureType::Poly1271
            } else {
                SignatureType::Eoa
            }
        });

    if matches!(signature_type, SignatureType::Poly1271) && funder.is_none() {
        return Err("Poly1271 签名类型必须设置 DEPOSIT_WALLET_ADDRESS".to_string());
    }
    if matches!(signature_type, SignatureType::Eoa) && funder.is_some() {
        return Err("EOA 签名类型不能同时设置 DEPOSIT_WALLET_ADDRESS/FUNDER_ADDRESS".to_string());
    }
    if matches!(funder, Some(address) if address == Address::ZERO) {
        return Err("DEPOSIT_WALLET_ADDRESS 不能是零地址".to_string());
    }

    Ok((funder, signature_type))
}

fn configured_builder_code() -> Result<Option<B256>, String> {
    let raw = std::env::var("POLYMARKET_BUILDER_CODE")
        .or_else(|_| std::env::var("BUILDER_CODE"))
        .ok()
        .map(|raw| raw.trim().to_owned())
        .filter(|raw| !raw.is_empty());

    let Some(raw) = raw else {
        return Ok(None);
    };

    let normalized = if raw.starts_with("0x") || raw.starts_with("0X") {
        raw
    } else {
        format!("0x{raw}")
    };
    let builder_code = B256::from_str(&normalized)
        .map_err(|e| format!("无效的 builder code，必须是 bytes32 hex: {e}"))?;
    if builder_code == B256::ZERO {
        return Err("BUILDER_CODE/POLYMARKET_BUILDER_CODE 不能是零值".to_string());
    }
    Ok(Some(builder_code))
}

fn resolve_trading_wallet_address(
    signer_address: Address,
    funder: Option<Address>,
    signature_type: SignatureType,
) -> Result<Address, String> {
    match signature_type {
        SignatureType::Eoa => Ok(signer_address),
        SignatureType::Proxy => funder
            .or_else(|| derive_proxy_wallet(signer_address, POLYGON))
            .ok_or_else(|| {
                "无法为当前链派生 Proxy funder 地址，请显式设置 FUNDER_ADDRESS".to_string()
            }),
        SignatureType::GnosisSafe => funder
            .or_else(|| derive_safe_wallet(signer_address, POLYGON))
            .ok_or_else(|| {
                "无法为当前链派生 Gnosis Safe funder 地址，请显式设置 FUNDER_ADDRESS".to_string()
            }),
        SignatureType::Poly1271 => {
            funder.ok_or_else(|| "Poly1271 签名类型必须设置 DEPOSIT_WALLET_ADDRESS".to_string())
        }
        _ => Err(format!("不支持的签名类型: {signature_type:?}")),
    }
}

pub fn configured_trading_wallet_address_for_signer(
    signer_address: Address,
) -> Result<Address, String> {
    let (funder, signature_type) = configured_auth_options()?;
    resolve_trading_wallet_address(signer_address, funder, signature_type)
}

pub async fn configured_trading_wallet_address() -> Result<Address, String> {
    let signer = get_cached_signer().await?;
    configured_trading_wallet_address_for_signer(signer.address())
}

pub fn configured_signature_type() -> Result<SignatureType, String> {
    configured_auth_options().map(|(_, signature_type)| signature_type)
}

pub async fn configured_owner_signer() -> Result<PrivateKeySigner, String> {
    get_cached_signer().await
}

pub fn configured_collateral_address() -> Result<Address, String> {
    contract_config(POLYGON, false)
        .map(|config| config.collateral)
        .ok_or_else(|| "无法获取 v2 collateral 合约配置".to_string())
}

pub fn configured_conditional_tokens_address() -> Result<Address, String> {
    contract_config(POLYGON, false)
        .map(|config| config.conditional_tokens)
        .ok_or_else(|| "无法获取 CTF 合约配置".to_string())
}

pub fn configured_exchange_v2_address(is_neg_risk: bool) -> Result<Address, String> {
    let config = contract_config(POLYGON, is_neg_risk)
        .ok_or_else(|| "无法获取 v2 exchange 合约配置".to_string())?;
    config
        .exchange_v2
        .ok_or_else(|| "当前 SDK contract_config 缺少 exchange_v2".to_string())
}

/// 🚀 获取或创建缓存的已认证 v2 CLOB Client
///
/// 首次调用执行完整 L2 认证流程（~300ms），后续调用直接返回缓存的 client（~0ms）。
/// Client 内部是 Arc 包装，clone 开销极小。
async fn get_builder_client() -> Result<(TradingClient, PrivateKeySigner), String> {
    // 快速路径：读缓存
    {
        let cache = CACHED_BUILDER_CLIENT.read().await;
        if let Some(ref client) = *cache {
            let signer = get_cached_signer().await?;
            return Ok((client.clone(), signer));
        }
    }
    // 慢路径：需要初始化
    let mut cache = CACHED_BUILDER_CLIENT.write().await;
    // 双重检查（其他任务可能已完成初始化）
    if let Some(ref client) = *cache {
        let signer = get_cached_signer().await?;
        return Ok((client.clone(), signer));
    }

    let _creds = get_credentials().await?;
    let signer = get_cached_signer().await?;

    let is_first = {
        let flag = FIRST_AUTH_DONE.read().await;
        !*flag
    };
    if is_first {
        println!("🔐 首次 L2 认证中...");
    }

    let config = if let Some(builder_code) = configured_builder_code()? {
        ClobConfig::builder()
            .use_server_time(true)
            .builder_code(builder_code)
            .build()
    } else {
        ClobConfig::builder().use_server_time(true).build()
    };
    let clob_host = configured_clob_host();
    let (funder, signature_type) = configured_auth_options()?;
    let mut auth_builder = ClobClient::new(&clob_host, config)
        .map_err(|e| format!("创建客户端失败: {}", e))?
        .authentication_builder(&signer)
        .signature_type(signature_type);

    if let Some(funder) = funder {
        auth_builder = auth_builder.funder(funder);
    }

    let client = auth_builder
        .authenticate()
        .await
        .map_err(|e| format!("L2 认证失败: {}", e))?;

    if is_first {
        let mut flag = FIRST_AUTH_DONE.write().await;
        *flag = true;
        println!("✅ L2 认证成功 (v2 CLOB Client 已缓存)");
    }

    let result = client.clone();
    *cache = Some(client);

    Ok((result, signer))
}

pub async fn get_trading_client() -> Result<(TradingClient, PrivateKeySigner), String> {
    get_builder_client().await
}

// ============================================================
// 以下是供 trade.rs 调用的公开函数
// ============================================================

/// 同步 pUSD (Collateral) 余额到 CLOB
/// 🔧 修复9: 带缓存，60秒内不重复同步，提高效率
pub async fn sync_usdc_balance() -> Result<Option<f64>, String> {
    let now = chrono::Utc::now().timestamp();

    // 🔧 检查缓存是否有效
    {
        let cache = USDC_BALANCE_CACHE.read().await;
        if let Some(ref cached) = *cache {
            if now - cached.last_sync < USDC_CACHE_TTL_SECS {
                // 缓存有效，直接返回
                return Ok(Some(cached.balance));
            }
        }
    }

    let (client, _signer) = get_builder_client().await?;

    let allowance_req = BalanceAllowanceRequest::builder()
        .asset_type(AssetType::Collateral)
        .build();

    if let Err(e) = client.update_balance_allowance(allowance_req.clone()).await {
        return Err(format!("同步 CLOB pUSD 余额失败: {}", e));
    }

    match client.balance_allowance(allowance_req).await {
        Ok(a) => {
            let balance = a.balance.to_string().parse().unwrap_or(0.0);

            // 🔧 更新缓存
            {
                let mut cache = USDC_BALANCE_CACHE.write().await;
                *cache = Some(UsdcBalanceCache {
                    balance,
                    last_sync: now,
                });
            }

            Ok(Some(balance))
        }
        Err(e) => Err(format!("查询 CLOB pUSD allowance 失败: {}", e)),
    }
}

fn floor_to_scale(value: Decimal, scale: u32) -> Decimal {
    value.trunc_with_scale(scale).normalize()
}

fn normalize_market_buy_principal_for_v2(amount: Decimal) -> Result<Decimal, String> {
    if amount.is_zero() || amount.is_sign_negative() {
        return Err("市价买入金额必须大于 0".to_string());
    }

    let normalized = floor_to_scale(amount, MARKET_BUY_MAKER_SCALE);
    if normalized.is_zero() {
        return Err("v2 市价买入金额精度调整后小于 $0.01".to_string());
    }
    Ok(normalized)
}

async fn normalize_market_buy_usdc_amount(
    client: &TradingClient,
    token_id: U256,
    amount: Decimal,
    worst_price: Option<Decimal>,
    user_usdc_balance: Decimal,
) -> Result<(Decimal, Decimal), String> {
    let requested = normalize_market_buy_principal_for_v2(amount)?;
    let budget = if user_usdc_balance.is_zero() || user_usdc_balance.is_sign_negative() {
        requested
    } else {
        user_usdc_balance
    };

    let price = match worst_price {
        Some(price) => price,
        None => client
            .calculate_market_price(
                token_id,
                Side::Buy,
                Amount::usdc(requested).map_err(|e| format!("金额错误: {}", e))?,
                OrderType::FAK,
            )
            .await
            .map_err(|e| format!("计算市价买入价格失败: {}", e))?,
    };

    let tick_size = client
        .tick_size(token_id)
        .await
        .map_err(|e| format!("查询 tick size 失败: {}", e))?
        .minimum_tick_size
        .as_decimal();
    let price = floor_to_scale(price, tick_size.scale());

    let market = client
        .market_by_token(token_id)
        .await
        .map_err(|e| format!("查询 CLOB market 失败: {}", e))?;
    let market_info = client
        .clob_market_info(&market.condition_id.to_string())
        .await
        .map_err(|e| format!("查询 CLOB market info 失败: {}", e))?;
    let (fee_rate, fee_exponent) = market_info
        .fee_details
        .as_ref()
        .map(|fd| (fd.rate, Decimal::from(fd.exponent)))
        .unwrap_or((Decimal::ZERO, Decimal::ZERO));

    let builder_taker_fee_rate = match configured_builder_code()? {
        Some(code) => {
            let rate = client
                .builder_fee_rate(code)
                .await
                .map_err(|e| format!("查询 builder fee 失败: {}", e))?;
            Decimal::from(rate.builder_taker_fee_rate_bps) / Decimal::from(10_000_u32)
        }
        None => Decimal::ZERO,
    };

    let fee_safe_amount = adjust_market_buy_amount(
        requested,
        budget,
        price,
        fee_rate,
        fee_exponent,
        builder_taker_fee_rate,
    )
    .map_err(|e| format!("计算 v2 市价买入金额失败: {}", e))?;
    let wire_amount = normalize_market_buy_principal_for_v2(fee_safe_amount)?;

    Ok((wire_amount, price))
}

/// 🔧 清除 pUSD 缓存（在余额变化后调用，如买入/卖出后）
pub async fn invalidate_usdc_cache() {
    let mut cache = USDC_BALANCE_CACHE.write().await;
    *cache = None;
}

/// 从 pUSD 缓存中扣减已花费金额（买入成功后立即调用，防止并发策略用旧余额判断）
pub async fn deduct_usdc_cache(amount: f64) {
    let mut cache = USDC_BALANCE_CACHE.write().await;
    if let Some(ref mut cached) = *cache {
        cached.balance = (cached.balance - amount).max(0.0);
    }
}

/// 同步条件代币 (Conditional) 余额到 CLOB
pub async fn sync_conditional_balance(token_id: &str) -> Result<f64, String> {
    let (client, _signer) = get_builder_client().await?;
    let token_id_u256 = parse_token_id(token_id)?;

    let allowance_req = BalanceAllowanceRequest::builder()
        .asset_type(AssetType::Conditional)
        .token_id(token_id_u256)
        .build();

    if let Err(e) = client.update_balance_allowance(allowance_req.clone()).await {
        println!("⚠️ 同步 CLOB 条件资产余额失败: {}", e);
    }

    match client.balance_allowance(allowance_req).await {
        Ok(a) => {
            // CLOB API 返回的 Decimal 与 Collateral 格式一致，不需要额外除法
            let balance: f64 = a.balance.to_string().parse().unwrap_or(0.0);
            tracing::debug!(token_id = token_id, raw_balance = %a.balance, parsed = balance, "Conditional balance");
            Ok(balance)
        }
        Err(e) => {
            println!("⚠️ 查询 CLOB allowance 失败: {}", e);
            Ok(0.0)
        }
    }
}

/// 提交市价单（单笔）
///
/// worst_price: 滑点保护价格，BUY 时表示最高可接受价格，不传则由 SDK 自动从 orderbook 计算
///
/// 注：批量场景请使用 `build_and_sign_market_buy()` + `post_signed_orders()`
#[allow(dead_code)]
pub async fn submit_market_order(
    token_id: &str,
    side: Side,
    amount: Decimal,
    worst_price: Option<Decimal>,
    user_usdc_balance: Decimal,
) -> Result<PostOrderResponse, String> {
    if crate::arb_strategy::onchainos_executor::enabled() {
        return crate::arb_strategy::onchainos_executor::submit_market_order(
            token_id,
            side,
            amount,
            worst_price,
        )
        .await;
    }

    let (client, signer) = get_builder_client().await?;
    let token_id_u256 = parse_token_id(token_id)?;

    let (amount, normalized_price) = if matches!(side, Side::Buy) {
        let (amount, price) = normalize_market_buy_usdc_amount(
            &client,
            token_id_u256,
            amount,
            worst_price,
            user_usdc_balance,
        )
        .await?;
        (amount, Some(price))
    } else {
        (amount, worst_price)
    };

    let mut builder = client
        .market_order()
        .token_id(token_id_u256)
        .side(side)
        .amount(Amount::usdc(amount).map_err(|e| format!("金额错误: {}", e))?);
    if matches!(side, Side::Buy) {
        builder = builder.user_usdc_balance(user_usdc_balance);
    }

    if let Some(wp) = normalized_price {
        builder = builder.price(wp);
    }

    let order = builder
        .build()
        .await
        .map_err(|e| format!("创建市价单失败: {}", e))?;

    let signed = client
        .sign(&signer, order)
        .await
        .map_err(|e| format!("签名订单失败: {}", e))?;

    let resp = client.post_order(signed).await.map_err(|e| {
        let msg = e.to_string();
        if msg.contains("not enough balance") || msg.contains("allowance") {
            format!(
                "提交订单失败: {}（请确认 pUSD 余额已同步并完成 approve）",
                msg
            )
        } else {
            format!("提交订单失败: {}", msg)
        }
    })?;

    // 🔧 验证 PostOrderResponse.success 字段
    if !resp.success {
        return Err(format!(
            "订单被拒: {}",
            resp.error_msg.as_deref().unwrap_or("unknown error")
        ));
    }
    Ok(resp)
}

/// 提交市价卖单（FAK 模式：立即成交或取消）
///
/// 用于止损场景，尽快以市价卖出，不挂单等待
///
/// 参数:
/// - token_id: 代币 ID
/// - shares: 卖出数量（shares）
pub async fn submit_market_sell(
    token_id: &str,
    shares: Decimal,
) -> Result<PostOrderResponse, String> {
    if crate::arb_strategy::onchainos_executor::enabled() {
        return crate::arb_strategy::onchainos_executor::submit_market_order(
            token_id,
            Side::Sell,
            shares,
            None,
        )
        .await;
    }

    let (client, signer) = get_builder_client().await?;
    let token_id_u256 = parse_token_id(token_id)?;

    let order = client
        .market_order()
        .token_id(token_id_u256)
        .side(Side::Sell)
        .amount(Amount::shares(shares).map_err(|e| format!("数量错误: {}", e))?)
        .build()
        .await
        .map_err(|e| format!("创建市价卖单失败: {}", e))?;

    let signed = client
        .sign(&signer, order)
        .await
        .map_err(|e| format!("签名订单失败: {}", e))?;

    let resp = client.post_order(signed).await.map_err(|e| {
        let msg = e.to_string();
        if msg.contains("not enough balance") || msg.contains("allowance") {
            format!(
                "市价卖出失败: {}（请确认 token 余额已同步并完成 CTF approve）",
                msg
            )
        } else if msg.contains("No opposing orders") {
            format!("市价卖出失败: 无买盘（市场可能流动性不足）")
        } else {
            format!("市价卖出失败: {}", msg)
        }
    })?;

    // 🔧 验证 PostOrderResponse.success 字段
    if !resp.success {
        return Err(format!(
            "市价卖出被拒: {}",
            resp.error_msg.as_deref().unwrap_or("unknown error")
        ));
    }
    Ok(resp)
}

/// 提交限价单（单笔，带过期时间）
///
/// 注：批量场景请使用 `build_and_sign_limit_buy()` + `post_signed_orders()`
#[allow(dead_code)]
pub async fn submit_limit_order(
    token_id: &str,
    side: Side,
    price: Decimal,
    size: Decimal,
) -> Result<PostOrderResponse, String> {
    submit_limit_order_with_expiry(token_id, side, price, size, None).await
}

/// 提交限价单（带自定义过期时间）
pub async fn submit_limit_order_with_expiry(
    token_id: &str,
    side: Side,
    price: Decimal,
    size: Decimal,
    expiry_minutes: Option<i64>,
) -> Result<PostOrderResponse, String> {
    if crate::arb_strategy::onchainos_executor::enabled() {
        return crate::arb_strategy::onchainos_executor::submit_limit_order_with_expiry(
            token_id,
            side,
            price,
            size,
            expiry_minutes,
        )
        .await;
    }

    let (client, signer) = get_builder_client().await?;
    let token_id_u256 = parse_token_id(token_id)?;

    // 计算过期时间（Polymarket 要求额外加 60 秒安全缓冲）
    let expiry = expiry_minutes.unwrap_or(DEFAULT_LIMIT_ORDER_EXPIRY_MINUTES);
    let expiration = Utc::now() + TimeDelta::seconds(60) + TimeDelta::minutes(expiry);

    // 使用 GTD (Good Till Date) 订单类型，设置过期时间
    let order = client
        .limit_order()
        .token_id(token_id_u256)
        .side(side)
        .price(price)
        .size(size)
        .order_type(OrderType::GTD)
        .expiration(expiration)
        .build()
        .await
        .map_err(|e| format!("创建限价单失败: {}", e))?;

    let signed = client
        .sign(&signer, order)
        .await
        .map_err(|e| format!("签名订单失败: {}", e))?;

    let resp = client.post_order(signed).await.map_err(|e| {
        let msg = e.to_string();
        if msg.contains("not enough balance") || msg.contains("allowance") {
            format!("提交订单失败: {}（请确认余额已同步并完成 approve）", msg)
        } else {
            format!("提交订单失败: {}", msg)
        }
    })?;

    // 🔧 验证 PostOrderResponse.success 字段
    if !resp.success {
        return Err(format!(
            "限价单被拒: {}",
            resp.error_msg.as_deref().unwrap_or("unknown error")
        ));
    }
    Ok(resp)
}

/// 构建并签名一个市价买单（不提交），用于批量提交
///
/// 返回 SignedOrder，调用者收集后通过 `post_signed_orders()` 一次性提交
pub async fn build_and_sign_market_buy(
    token_id: &str,
    amount: Decimal,
    worst_price: Option<Decimal>,
    user_usdc_balance: Decimal,
) -> Result<(polymarket_client_sdk_v2::clob::types::SignedOrder, String), String> {
    let (client, signer) = get_builder_client().await?;
    let token_id_u256 = parse_token_id(token_id)?;
    let (amount, price) = normalize_market_buy_usdc_amount(
        &client,
        token_id_u256,
        amount,
        worst_price,
        user_usdc_balance,
    )
    .await?;

    let mut builder = client
        .market_order()
        .token_id(token_id_u256)
        .side(Side::Buy)
        .amount(Amount::usdc(amount).map_err(|e| format!("金额错误: {}", e))?)
        .user_usdc_balance(user_usdc_balance);

    builder = builder.price(price);

    let order = builder
        .build()
        .await
        .map_err(|e| format!("创建市价单失败: {}", e))?;

    let signed = client
        .sign(&signer, order)
        .await
        .map_err(|e| format!("签名失败: {}", e))?;

    Ok((signed, token_id.to_string()))
}

/// 构建并签名一个限价买单（不提交），用于批量提交
pub async fn build_and_sign_limit_buy(
    token_id: &str,
    price: Decimal,
    size: Decimal,
) -> Result<(polymarket_client_sdk_v2::clob::types::SignedOrder, String), String> {
    let (client, signer) = get_builder_client().await?;
    let token_id_u256 = parse_token_id(token_id)?;

    let expiration = Utc::now()
        + TimeDelta::seconds(60)
        + TimeDelta::minutes(DEFAULT_LIMIT_ORDER_EXPIRY_MINUTES);

    let order = client
        .limit_order()
        .token_id(token_id_u256)
        .side(Side::Buy)
        .price(price)
        .size(size)
        .order_type(OrderType::GTD)
        .expiration(expiration)
        .build()
        .await
        .map_err(|e| format!("创建限价单失败: {}", e))?;

    let signed = client
        .sign(&signer, order)
        .await
        .map_err(|e| format!("签名失败: {}", e))?;

    Ok((signed, token_id.to_string()))
}

/// 批量提交已签名的订单（一次 HTTP 请求，最多 15 个）
///
/// 比逐个 `post_order()` 节省 N-1 次 HTTP 往返（~200ms/次）
pub async fn post_signed_orders(
    orders: Vec<polymarket_client_sdk_v2::clob::types::SignedOrder>,
) -> Result<Vec<PostOrderResponse>, String> {
    if orders.is_empty() {
        return Ok(Vec::new());
    }
    let (client, _signer) = get_builder_client().await?;
    let responses = client.post_orders(orders).await.map_err(|e| {
        let msg = e.to_string();
        if msg.contains("not enough balance") || msg.contains("allowance") {
            format!(
                "批量提交失败: {}（请确认 pUSD 余额已同步并完成 approve）",
                msg
            )
        } else {
            format!("批量提交失败: {}", msg)
        }
    })?;

    for resp in &responses {
        if !resp.success {
            tracing::warn!(
                order_id = %resp.order_id,
                error = ?resp.error_msg,
                "批量订单中有被拒订单"
            );
        }
    }

    Ok(responses)
}

/// 查询订单状态
/// 返回 (状态, 已成交数量, 原始数量, 订单价格)
pub async fn query_order(order_id: &str) -> Result<(OrderStatusType, f64, f64, f64), String> {
    let (client, _signer) = get_builder_client().await?;

    let order = client
        .order(order_id)
        .await
        .map_err(|e| format!("查询订单失败: {}", e))?;

    let size_matched: f64 = order.size_matched.to_string().parse().unwrap_or(0.0);
    let original_size: f64 = order.original_size.to_string().parse().unwrap_or(0.0);
    let order_price: f64 = order.price.to_string().parse().unwrap_or(0.0);

    Ok((order.status, size_matched, original_size, order_price))
}

/// 取消订单
pub async fn cancel_order_by_id(order_id: &str) -> Result<bool, String> {
    if crate::arb_strategy::onchainos_executor::enabled() {
        return crate::arb_strategy::onchainos_executor::cancel_order_by_id(order_id).await;
    }

    let (client, _signer) = get_builder_client().await?;

    let result = client
        .cancel_order(order_id)
        .await
        .map_err(|e| format!("取消订单失败: {}", e))?;

    Ok(result.canceled.contains(&order_id.to_string()))
}

/// 使所有缓存失效（凭证 + Builder Client + Signer）
#[allow(dead_code)]
pub async fn invalidate_cache() {
    let mut cache = CACHED_CREDS.write().await;
    *cache = None;
    let mut flag = FIRST_AUTH_DONE.write().await;
    *flag = false;
    let mut client_cache = CACHED_BUILDER_CLIENT.write().await;
    *client_cache = None;
    let mut signer_cache = CACHED_SIGNER.write().await;
    *signer_cache = None;
    println!("🔄 CLOB 所有缓存已清除（凭证 + Client + Signer）");
}

// ============================================================
// CLOB v2 L2 credentials — 供 REST/WebSocket 共用
// ============================================================

/// 缓存从私钥派生的 L2 API 凭证
struct L2Credentials {
    api_key: String,
    api_secret: String,
    passphrase: String,
}
static CACHED_L2_CREDS: LazyLock<tokio::sync::Mutex<Option<L2Credentials>>> =
    LazyLock::new(|| tokio::sync::Mutex::new(None));

/// 派生 L2 API 凭证（首次调用会与 CLOB 通信，后续使用缓存）
async fn get_l2_credentials(private_key: &str) -> Result<(String, String, String), String> {
    {
        let cache = CACHED_L2_CREDS.lock().await;
        if let Some(c) = cache.as_ref() {
            return Ok((
                c.api_key.clone(),
                c.api_secret.clone(),
                c.passphrase.clone(),
            ));
        }
    }

    let signer = LocalSigner::from_str(private_key)
        .map_err(|e| format!("无效的私钥: {}", e))?
        .with_chain_id(Some(POLYGON));

    let config = ClobConfig::builder().use_server_time(true).build();
    let clob_host = configured_clob_host();
    let unauth_client =
        ClobClient::new(&clob_host, config).map_err(|e| format!("创建客户端失败: {}", e))?;

    let creds = unauth_client
        .create_or_derive_api_key(&signer, None)
        .await
        .map_err(|e| format!("派生 L2 凭证失败: {}", e))?;

    use secrecy::ExposeSecret;
    let key = creds.key().to_string();
    let secret = creds.secret().expose_secret().to_string();
    let pass = creds.passphrase().expose_secret().to_string();

    let mut cache = CACHED_L2_CREDS.lock().await;
    *cache = Some(L2Credentials {
        api_key: key.clone(),
        api_secret: secret.clone(),
        passphrase: pass.clone(),
    });

    println!("💓 L2 API 凭证已派生成功");
    Ok((key, secret, pass))
}

/// 派生或读取缓存的 v2 L2 credentials，供 WebSocket 用户通道复用。
pub async fn derive_l2_credentials() -> Result<Credentials, String> {
    let private_key =
        std::env::var("PRIVATE_KEY").map_err(|_| "PRIVATE_KEY 环境变量未设置".to_string())?;
    let (key, secret, passphrase) = get_l2_credentials(&private_key).await?;
    let api_key = key.parse().map_err(|e| format!("API Key 格式错误: {e}"))?;

    Ok(Credentials::new(api_key, secret, passphrase))
}

#[cfg(test)]
mod tests {
    use super::*;
    use polymarket_client_sdk_v2::types::address;
    use polymarket_client_sdk_v2::{derive_proxy_wallet, derive_safe_wallet};
    use rust_decimal_macros::dec;

    #[test]
    fn trading_wallet_identity_uses_deposit_wallet_for_poly1271() {
        let signer = address!("0x1111111111111111111111111111111111111111");
        let deposit_wallet = address!("0x2222222222222222222222222222222222222222");

        let resolved =
            resolve_trading_wallet_address(signer, Some(deposit_wallet), SignatureType::Poly1271)
                .expect("deposit wallet identity should resolve");

        assert_eq!(resolved, deposit_wallet);
    }

    #[test]
    fn trading_wallet_identity_keeps_eoa_without_funder() {
        let signer = address!("0x1111111111111111111111111111111111111111");

        let resolved = resolve_trading_wallet_address(signer, None, SignatureType::Eoa)
            .expect("eoa identity should resolve");

        assert_eq!(resolved, signer);
    }

    #[test]
    fn trading_wallet_identity_derives_proxy_and_safe_funders() {
        let signer = address!("0x1111111111111111111111111111111111111111");

        let proxy = resolve_trading_wallet_address(signer, None, SignatureType::Proxy)
            .expect("proxy identity should resolve");
        let safe = resolve_trading_wallet_address(signer, None, SignatureType::GnosisSafe)
            .expect("safe identity should resolve");

        assert_eq!(proxy, derive_proxy_wallet(signer, POLYGON).unwrap());
        assert_eq!(safe, derive_safe_wallet(signer, POLYGON).unwrap());
    }

    #[test]
    fn v2_market_buy_principal_is_floored_to_backend_precision() {
        assert_eq!(
            normalize_market_buy_principal_for_v2(dec!(0.643188)).unwrap(),
            dec!(0.64)
        );
        assert_eq!(
            normalize_market_buy_principal_for_v2(dec!(55.129999)).unwrap(),
            dec!(55.12)
        );
    }

    #[test]
    fn v2_market_buy_rejects_amounts_below_one_cent_after_precision() {
        assert!(normalize_market_buy_principal_for_v2(dec!(0.009999)).is_err());
        assert!(normalize_market_buy_principal_for_v2(dec!(0)).is_err());
    }
}
