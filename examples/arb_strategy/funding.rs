//! USDC.e -> pUSD funding helpers.

use std::str::FromStr;
use std::time::Duration;

use alloy::dyn_abi::Eip712Domain;
use alloy::hex;
use alloy::primitives::{Address, Bytes, Signature, U256, address};
use alloy::providers::ProviderBuilder;
use alloy::signers::Signer as AlloySigner;
use alloy::signers::local::PrivateKeySigner;
use alloy::sol;
use alloy::sol_types::{SolCall as _, SolStruct as _};
use axum::{Json as RequestJson, response::Json};
use polymarket_client_sdk_v2::POLYGON;
use polymarket_client_sdk_v2::clob::types::SignatureType;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};

use crate::arb_strategy::clob_client;

const USDCE_ADDRESS: Address = address!("0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174");
const COLLATERAL_ONRAMP_ADDRESS: Address = address!("0x93070a847efEf7F70739046A929D47a521F5B8ee");
const COLLATERAL_OFFRAMP_ADDRESS: Address = address!("0x2957922Eb93258b93368531d39fAcCA3B4dC5854");
const SAFE_MULTISEND_ADDRESS: Address = address!("0xA238CBeb142c10Ef7Ad8442C6D1f9E89e07e7761");
const DEPOSIT_WALLET_FACTORY: &str = "0x00000000000Fb5C9ADea0298D729A0CB3823Cc07";
const DEPOSIT_WALLET_NAME: Option<std::borrow::Cow<'static, str>> =
    Some(std::borrow::Cow::Borrowed("DepositWallet"));
const DEPOSIT_WALLET_VERSION: Option<std::borrow::Cow<'static, str>> =
    Some(std::borrow::Cow::Borrowed("1"));
const TOKEN_DECIMALS: u64 = 1_000_000;
const DEFAULT_RELAYER_HOST: &str = "https://relayer-v2.polymarket.com";
const RELAYER_POLL_TIMEOUT_SECS: u64 = 90;
const RELAYER_POLL_INTERVAL_SECS: u64 = 2;
const DEPOSIT_WALLET_BATCH_DEADLINE_SECS: i64 = 600;
const SAFE_OPERATION_CALL: u8 = 0;
const SAFE_OPERATION_DELEGATECALL: u8 = 1;

sol! {
    struct Call {
        address target;
        uint256 value;
        bytes data;
    }

    struct Batch {
        address wallet;
        uint256 nonce;
        uint256 deadline;
        Call[] calls;
    }

    struct SafeTx {
        address to;
        uint256 value;
        bytes data;
        uint8 operation;
        uint256 safeTxGas;
        uint256 baseGas;
        uint256 gasPrice;
        address gasToken;
        address refundReceiver;
        uint256 nonce;
    }

    #[sol(rpc)]
    interface IERC20 {
        function balanceOf(address owner) external view returns (uint256);
        function allowance(address owner, address spender) external view returns (uint256);
        function approve(address spender, uint256 value) external returns (bool);
    }

    #[sol(rpc)]
    interface ICollateralOnramp {
        function wrap(address _asset, address _to, uint256 _amount) external;
    }

    #[sol(rpc)]
    interface ICollateralOfframp {
        function unwrap(address _asset, address _to, uint256 _amount) external;
    }

    interface ISafeMultisend {
        function multiSend(bytes transactions) external;
    }
}

#[derive(Debug, Serialize)]
pub struct FundingInfo {
    pub owner_address: String,
    pub trading_wallet: String,
    pub signature_type: String,
    pub usdce_address: String,
    pub collateral_onramp: String,
    pub collateral_offramp: String,
    pub owner_usdce_balance: f64,
    pub owner_usdce_allowance_to_onramp: f64,
    pub trading_pusd_balance: f64,
    pub trading_pusd_allowance_to_offramp: f64,
    pub error: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct WrapUsdceRequest {
    pub amount: Option<String>,
    #[serde(default)]
    pub use_max: bool,
}

#[derive(Debug, Serialize)]
pub struct WrapUsdceResponse {
    pub success: bool,
    pub message: String,
    pub tx_hashes: Vec<String>,
    pub wrapped_amount: Option<f64>,
    pub synced_pusd_balance: Option<f64>,
}

#[derive(Debug, Deserialize)]
pub struct UnwrapPusdRequest {
    pub amount: Option<String>,
    #[serde(default)]
    pub use_max: bool,
    pub recipient: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct UnwrapPusdResponse {
    pub success: bool,
    pub message: String,
    pub tx_hashes: Vec<String>,
    pub unwrapped_amount: Option<f64>,
    pub recipient: Option<String>,
    pub synced_pusd_balance: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RelayCall {
    pub(crate) target: Address,
    pub(crate) value: U256,
    pub(crate) data: String,
}

#[derive(Debug, Clone, Serialize)]
struct DepositWalletCallWire {
    target: String,
    value: String,
    data: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct DepositWalletParams {
    deposit_wallet: String,
    deadline: String,
    calls: Vec<DepositWalletCallWire>,
}

#[derive(Debug, Clone, Serialize)]
struct DepositWalletSubmitBody {
    #[serde(rename = "type")]
    transaction_type: &'static str,
    from: String,
    to: String,
    nonce: String,
    signature: String,
    #[serde(rename = "depositWalletParams")]
    deposit_wallet_params: DepositWalletParams,
}

#[derive(Debug, Clone)]
struct SafeTransaction {
    target: Address,
    value: U256,
    data: String,
    operation: u8,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct SafeSignatureParams {
    gas_price: String,
    operation: String,
    #[serde(rename = "safeTxnGas")]
    safe_txn_gas: String,
    base_gas: String,
    gas_token: String,
    refund_receiver: String,
}

#[derive(Debug, Clone, Serialize)]
struct SafeSubmitBody {
    #[serde(rename = "type")]
    transaction_type: &'static str,
    from: String,
    to: String,
    #[serde(rename = "proxyWallet")]
    proxy_wallet: String,
    data: String,
    nonce: String,
    signature: String,
    #[serde(rename = "signatureParams")]
    signature_params: SafeSignatureParams,
    metadata: String,
}

#[derive(Debug, Clone, Deserialize)]
struct RelayerNonceResponse {
    nonce: String,
}

#[derive(Debug, Clone, Deserialize)]
struct RelayerSubmitResponse {
    #[serde(rename = "transactionID")]
    transaction_id: String,
    state: String,
}

#[derive(Debug, Clone, Deserialize)]
struct RelayerDeployedResponse {
    deployed: bool,
}

#[derive(Debug, Clone, Deserialize)]
struct RelayerTransaction {
    #[serde(rename = "transactionID")]
    transaction_id: String,
    #[serde(rename = "transactionHash", default)]
    transaction_hash: String,
    state: String,
}

#[derive(Debug, Clone)]
struct RelayerAuth {
    api_key: String,
    api_key_address: Address,
}

fn get_rpc_url() -> String {
    std::env::var("POLYGON_RPC_URL").unwrap_or_else(|_| "https://polygon-rpc.com".to_owned())
}

fn format_address(address: Address) -> String {
    format!("{address:#x}")
}

fn format_units(raw: U256) -> f64 {
    let decimal = Decimal::from_str(&raw.to_string()).unwrap_or(Decimal::ZERO);
    (decimal / Decimal::from(TOKEN_DECIMALS))
        .to_f64()
        .unwrap_or(0.0)
}

pub(crate) fn usd_amount_to_base_units(raw: &str) -> Result<U256, String> {
    let amount = Decimal::from_str(raw.trim()).map_err(|e| format!("金额格式无效: {e}"))?;
    if amount <= Decimal::ZERO {
        return Err("金额必须大于 0".to_owned());
    }

    let scaled = amount * Decimal::from(TOKEN_DECIMALS);
    if scaled.fract() != Decimal::ZERO {
        return Err("USDC.e/pUSD 最多支持 6 位小数".to_owned());
    }

    let units = scaled
        .to_u128()
        .ok_or_else(|| "金额过大，无法转换为 base units".to_owned())?;
    Ok(U256::from(units))
}

fn configured_signature_type_label() -> String {
    clob_client::configured_signature_type()
        .map(|signature_type| match signature_type {
            polymarket_client_sdk_v2::clob::types::SignatureType::Eoa => "EOA".to_owned(),
            polymarket_client_sdk_v2::clob::types::SignatureType::Proxy => "PROXY".to_owned(),
            polymarket_client_sdk_v2::clob::types::SignatureType::GnosisSafe => {
                "GNOSIS_SAFE".to_owned()
            }
            polymarket_client_sdk_v2::clob::types::SignatureType::Poly1271 => {
                "POLY_1271".to_owned()
            }
            _ => format!("{signature_type:?}"),
        })
        .unwrap_or_else(|e| format!("UNKNOWN ({e})"))
}

fn configured_relayer_host() -> String {
    std::env::var("POLYMARKET_RELAYER_HOST")
        .or_else(|_| std::env::var("RELAYER_URL"))
        .ok()
        .map(|raw| raw.trim().trim_end_matches('/').to_owned())
        .filter(|raw| !raw.is_empty())
        .unwrap_or_else(|| DEFAULT_RELAYER_HOST.to_owned())
}

fn relayer_auth_for_owner(owner: Address) -> Result<RelayerAuth, String> {
    let api_key = std::env::var("RELAYER_API_KEY")
        .map(|raw| raw.trim().to_owned())
        .map_err(|_| "未设置 RELAYER_API_KEY，无法通过 relayer 执行 pUSD unwrap".to_owned())?;
    if api_key.is_empty() {
        return Err("RELAYER_API_KEY 为空，无法通过 relayer 执行 pUSD unwrap".to_owned());
    }

    let api_key_address_raw = std::env::var("RELAYER_API_KEY_ADDRESS")
        .map(|raw| raw.trim().to_owned())
        .map_err(|_| {
            "未设置 RELAYER_API_KEY_ADDRESS，必须使用拥有 relayer key 的 owner EOA 地址".to_owned()
        })?;
    let api_key_address = api_key_address_raw
        .parse::<Address>()
        .map_err(|e| format!("RELAYER_API_KEY_ADDRESS 无效: {e}"))?;

    if api_key_address != owner {
        return Err(format!(
            "RELAYER_API_KEY_ADDRESS 必须等于 owner EOA {}，当前是 {}。",
            format_address(owner),
            format_address(api_key_address)
        ));
    }

    Ok(RelayerAuth {
        api_key,
        api_key_address,
    })
}

fn relayer_request(
    client: &reqwest::Client,
    method: reqwest::Method,
    url: String,
    auth: &RelayerAuth,
) -> reqwest::RequestBuilder {
    client
        .request(method, url)
        .header("RELAYER_API_KEY", &auth.api_key)
        .header(
            "RELAYER_API_KEY_ADDRESS",
            format_address(auth.api_key_address),
        )
}

async fn fetch_relayer_nonce(
    client: &reqwest::Client,
    host: &str,
    auth: &RelayerAuth,
    owner: Address,
    tx_type: &str,
) -> Result<String, String> {
    let url = format!(
        "{host}/nonce?address={}&type={tx_type}",
        format_address(owner)
    );
    let resp = relayer_request(client, reqwest::Method::GET, url, auth)
        .send()
        .await
        .map_err(|e| format!("获取 relayer {tx_type} nonce 失败: {e}"))?;
    let status = resp.status();
    let text = resp
        .text()
        .await
        .map_err(|e| format!("读取 relayer nonce 响应失败: {e}"))?;
    if !status.is_success() {
        return Err(format!(
            "获取 relayer {tx_type} nonce 失败 HTTP {status}: {text}"
        ));
    }
    let parsed: RelayerNonceResponse = serde_json::from_str(&text)
        .map_err(|e| format!("解析 relayer nonce 响应失败: {e}; body={text}"))?;
    Ok(parsed.nonce)
}

async fn ensure_safe_deployed(
    client: &reqwest::Client,
    host: &str,
    safe_wallet: Address,
) -> Result<(), String> {
    let url = format!("{host}/deployed?address={}", format_address(safe_wallet));
    let resp = client
        .get(url)
        .send()
        .await
        .map_err(|e| format!("检查 Safe 部署状态失败: {e}"))?;
    let status = resp.status();
    let text = resp
        .text()
        .await
        .map_err(|e| format!("读取 Safe 部署状态失败: {e}"))?;
    if !status.is_success() {
        return Err(format!("检查 Safe 部署状态失败 HTTP {status}: {text}"));
    }
    let parsed: RelayerDeployedResponse = serde_json::from_str(&text)
        .map_err(|e| format!("解析 Safe 部署状态失败: {e}; body={text}"))?;
    if !parsed.deployed {
        return Err(format!(
            "交易钱包 Safe {} 尚未部署，无法通过 relayer unwrap",
            format_address(safe_wallet)
        ));
    }
    Ok(())
}

async fn poll_relayer_transaction(
    client: &reqwest::Client,
    host: &str,
    auth: &RelayerAuth,
    transaction_id: &str,
) -> Result<RelayerTransaction, String> {
    let mut last_state = String::new();

    for _ in 0..(RELAYER_POLL_TIMEOUT_SECS / RELAYER_POLL_INTERVAL_SECS) {
        let url = format!("{host}/transaction?id={transaction_id}");
        let resp = relayer_request(client, reqwest::Method::GET, url, auth)
            .send()
            .await
            .map_err(|e| format!("查询 relayer 交易状态失败: {e}"))?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| format!("读取 relayer 交易状态响应失败: {e}"))?;
        if !status.is_success() {
            return Err(format!("查询 relayer 交易状态失败 HTTP {status}: {text}"));
        }

        let transactions: Vec<RelayerTransaction> = serde_json::from_str(&text)
            .map_err(|e| format!("解析 relayer 交易状态失败: {e}; body={text}"))?;
        if let Some(tx) = transactions.into_iter().next() {
            last_state = tx.state.clone();
            match tx.state.as_str() {
                "STATE_CONFIRMED" | "STATE_MINED" => return Ok(tx),
                "STATE_FAILED" | "STATE_INVALID" => {
                    return Err(format!(
                        "relayer 交易失败: {} ({})",
                        tx.state, tx.transaction_id
                    ));
                }
                _ => {}
            }
        }

        tokio::time::sleep(Duration::from_secs(RELAYER_POLL_INTERVAL_SECS)).await;
    }

    Err(format!(
        "relayer 交易 {} 等待超时，最后状态: {}",
        transaction_id,
        if last_state.is_empty() {
            "unknown"
        } else {
            &last_state
        }
    ))
}

fn relay_call_to_wire(call: &RelayCall) -> DepositWalletCallWire {
    DepositWalletCallWire {
        target: format_address(call.target),
        value: call.value.to_string(),
        data: call.data.clone(),
    }
}

fn relay_call_to_eip712(call: &RelayCall) -> Result<Call, String> {
    Ok(Call {
        target: call.target,
        value: call.value,
        data: Bytes::from(decode_hex_data(&call.data)?),
    })
}

fn decode_hex_data(data: &str) -> Result<Vec<u8>, String> {
    let stripped = data.strip_prefix("0x").unwrap_or(data);
    hex::decode(stripped).map_err(|e| format!("无效 calldata hex: {e}"))
}

pub(crate) fn encode_relay_call_data(bytes: Vec<u8>) -> String {
    hex::encode_prefixed(bytes)
}

fn build_unwrap_relay_calls(
    pusd_address: Address,
    pusd_allowance_to_offramp: U256,
    recipient: Address,
    amount: U256,
) -> Vec<RelayCall> {
    let mut calls = Vec::with_capacity(2);

    if pusd_allowance_to_offramp < amount {
        let approve_data = IERC20::approveCall {
            spender: COLLATERAL_OFFRAMP_ADDRESS,
            value: amount,
        }
        .abi_encode();
        calls.push(RelayCall {
            target: pusd_address,
            value: U256::ZERO,
            data: encode_relay_call_data(approve_data),
        });
    }

    let unwrap_data = ICollateralOfframp::unwrapCall {
        _asset: USDCE_ADDRESS,
        _to: recipient,
        _amount: amount,
    }
    .abi_encode();
    calls.push(RelayCall {
        target: COLLATERAL_OFFRAMP_ADDRESS,
        value: U256::ZERO,
        data: encode_relay_call_data(unwrap_data),
    });

    calls
}

fn aggregate_safe_transaction(calls: &[RelayCall]) -> Result<SafeTransaction, String> {
    if calls.len() == 1 {
        let call = &calls[0];
        return Ok(SafeTransaction {
            target: call.target,
            value: call.value,
            data: call.data.clone(),
            operation: SAFE_OPERATION_CALL,
        });
    }

    let mut packed = Vec::new();
    for call in calls {
        let data = decode_hex_data(&call.data)?;
        packed.push(SAFE_OPERATION_CALL);
        packed.extend_from_slice(call.target.as_slice());
        packed.extend_from_slice(&call.value.to_be_bytes::<32>());
        packed.extend_from_slice(&U256::from(data.len()).to_be_bytes::<32>());
        packed.extend_from_slice(&data);
    }

    let multisend_data = ISafeMultisend::multiSendCall {
        transactions: Bytes::from(packed),
    }
    .abi_encode();

    Ok(SafeTransaction {
        target: SAFE_MULTISEND_ADDRESS,
        value: U256::ZERO,
        data: encode_relay_call_data(multisend_data),
        operation: SAFE_OPERATION_DELEGATECALL,
    })
}

fn pack_safe_signature(signature: Signature) -> String {
    let mut bytes = signature.as_bytes();
    bytes[64] = match bytes[64] {
        0 | 1 => bytes[64] + 31,
        27 | 28 => bytes[64] + 4,
        other => other,
    };
    hex::encode_prefixed(bytes)
}

async fn sign_safe_transaction(
    signer: &PrivateKeySigner,
    safe_wallet: Address,
    tx: &SafeTransaction,
    nonce: &str,
) -> Result<String, String> {
    let nonce_u256 =
        U256::from_str(nonce).map_err(|e| format!("relayer SAFE nonce 不是有效 uint256: {e}"))?;
    let data = Bytes::from(decode_hex_data(&tx.data)?);
    let payload = SafeTx {
        to: tx.target,
        value: tx.value,
        data,
        operation: tx.operation,
        safeTxGas: U256::ZERO,
        baseGas: U256::ZERO,
        gasPrice: U256::ZERO,
        gasToken: Address::ZERO,
        refundReceiver: Address::ZERO,
        nonce: nonce_u256,
    };
    let domain = Eip712Domain {
        chain_id: Some(U256::from(POLYGON)),
        verifying_contract: Some(safe_wallet),
        ..Eip712Domain::default()
    };
    let safe_hash = payload.eip712_signing_hash(&domain);
    let signature = signer
        .sign_message(safe_hash.as_slice())
        .await
        .map_err(|e| format!("签名 SAFE relayer 交易失败: {e}"))?;

    Ok(pack_safe_signature(signature))
}

fn safe_submit_body(
    owner: Address,
    safe_wallet: Address,
    tx: SafeTransaction,
    nonce: String,
    signature: String,
    metadata: impl Into<String>,
) -> SafeSubmitBody {
    SafeSubmitBody {
        transaction_type: "SAFE",
        from: format_address(owner),
        to: format_address(tx.target),
        proxy_wallet: format_address(safe_wallet),
        data: tx.data,
        nonce,
        signature,
        signature_params: SafeSignatureParams {
            gas_price: "0".to_owned(),
            operation: tx.operation.to_string(),
            safe_txn_gas: "0".to_owned(),
            base_gas: "0".to_owned(),
            gas_token: format_address(Address::ZERO),
            refund_receiver: format_address(Address::ZERO),
        },
        metadata: metadata.into(),
    }
}

fn deposit_wallet_submit_body(
    owner: Address,
    deposit_wallet: Address,
    nonce: impl Into<String>,
    deadline: impl Into<String>,
    signature: impl Into<String>,
    calls: Vec<RelayCall>,
) -> DepositWalletSubmitBody {
    DepositWalletSubmitBody {
        transaction_type: "WALLET",
        from: format_address(owner),
        to: DEPOSIT_WALLET_FACTORY.to_owned(),
        nonce: nonce.into(),
        signature: signature.into(),
        deposit_wallet_params: DepositWalletParams {
            deposit_wallet: format_address(deposit_wallet),
            deadline: deadline.into(),
            calls: calls.iter().map(relay_call_to_wire).collect(),
        },
    }
}

async fn submit_safe_relayer_batch(
    signer: &PrivateKeySigner,
    safe_wallet: Address,
    calls: Vec<RelayCall>,
    metadata: impl Into<String>,
) -> Result<RelayerTransaction, String> {
    let owner = signer.address();
    let auth = relayer_auth_for_owner(owner)?;
    let host = configured_relayer_host();
    let client = reqwest::Client::new();

    ensure_safe_deployed(&client, &host, safe_wallet).await?;
    let nonce = fetch_relayer_nonce(&client, &host, &auth, owner, "SAFE").await?;
    let safe_tx = aggregate_safe_transaction(&calls)?;
    let signature = sign_safe_transaction(signer, safe_wallet, &safe_tx, &nonce).await?;
    let body = safe_submit_body(owner, safe_wallet, safe_tx, nonce, signature, metadata);

    let url = format!("{host}/submit");
    let resp = relayer_request(&client, reqwest::Method::POST, url, &auth)
        .json(&body)
        .send()
        .await
        .map_err(|e| format!("提交 relayer SAFE batch 失败: {e}"))?;
    let status = resp.status();
    let text = resp
        .text()
        .await
        .map_err(|e| format!("读取 relayer submit 响应失败: {e}"))?;
    if !status.is_success() {
        return Err(format!(
            "提交 relayer SAFE batch 失败 HTTP {status}: {text}"
        ));
    }

    let submitted: RelayerSubmitResponse = serde_json::from_str(&text)
        .map_err(|e| format!("解析 relayer submit 响应失败: {e}; body={text}"))?;
    println!(
        "💸 relayer SAFE batch 已提交: {} ({})",
        submitted.transaction_id, submitted.state
    );

    poll_relayer_transaction(&client, &host, &auth, &submitted.transaction_id).await
}

async fn submit_deposit_wallet_relayer_batch(
    signer: &PrivateKeySigner,
    deposit_wallet: Address,
    calls: Vec<RelayCall>,
) -> Result<RelayerTransaction, String> {
    let owner = signer.address();
    let auth = relayer_auth_for_owner(owner)?;
    let host = configured_relayer_host();
    let client = reqwest::Client::new();
    let nonce = fetch_relayer_nonce(&client, &host, &auth, owner, "WALLET").await?;
    let nonce_u256 = U256::from_str(&nonce)
        .map_err(|e| format!("relayer WALLET nonce 不是有效 uint256: {e}"))?;
    let deadline_secs = chrono::Utc::now()
        .timestamp()
        .checked_add(DEPOSIT_WALLET_BATCH_DEADLINE_SECS)
        .ok_or_else(|| "计算 relayer batch deadline 溢出".to_owned())?;
    let deadline = U256::from(deadline_secs as u64);

    let eip712_calls = calls
        .iter()
        .map(relay_call_to_eip712)
        .collect::<Result<Vec<_>, _>>()?;
    let batch = Batch {
        wallet: deposit_wallet,
        nonce: nonce_u256,
        deadline,
        calls: eip712_calls,
    };
    let domain = Eip712Domain {
        name: DEPOSIT_WALLET_NAME,
        version: DEPOSIT_WALLET_VERSION,
        chain_id: Some(U256::from(POLYGON)),
        verifying_contract: Some(deposit_wallet),
        ..Eip712Domain::default()
    };
    let signature = signer
        .sign_hash(&batch.eip712_signing_hash(&domain))
        .await
        .map_err(|e| format!("签名 deposit wallet relayer batch 失败: {e}"))?
        .to_string();
    let body = deposit_wallet_submit_body(
        owner,
        deposit_wallet,
        nonce,
        deadline.to_string(),
        signature,
        calls,
    );

    let url = format!("{host}/submit");
    let resp = relayer_request(&client, reqwest::Method::POST, url, &auth)
        .json(&body)
        .send()
        .await
        .map_err(|e| format!("提交 relayer WALLET batch 失败: {e}"))?;
    let status = resp.status();
    let text = resp
        .text()
        .await
        .map_err(|e| format!("读取 relayer submit 响应失败: {e}"))?;
    if !status.is_success() {
        return Err(format!(
            "提交 relayer WALLET batch 失败 HTTP {status}: {text}"
        ));
    }

    let submitted: RelayerSubmitResponse = serde_json::from_str(&text)
        .map_err(|e| format!("解析 relayer submit 响应失败: {e}; body={text}"))?;
    println!(
        "💸 relayer WALLET batch 已提交: {} ({})",
        submitted.transaction_id, submitted.state
    );

    poll_relayer_transaction(&client, &host, &auth, &submitted.transaction_id).await
}

pub(crate) async fn submit_relayer_batch(
    signer: &PrivateKeySigner,
    trading_wallet: Address,
    signature_type: SignatureType,
    calls: Vec<RelayCall>,
    metadata: impl Into<String>,
) -> Result<String, String> {
    let metadata = metadata.into();
    let tx = match signature_type {
        SignatureType::GnosisSafe => {
            submit_safe_relayer_batch(signer, trading_wallet, calls, metadata).await?
        }
        SignatureType::Poly1271 => {
            submit_deposit_wallet_relayer_batch(signer, trading_wallet, calls).await?
        }
        _ => {
            return Err(format!(
                "当前签名模式 {:?} 需要从交易钱包发起链上交易；目前 relayer batch 已接入 GNOSIS_SAFE 和 POLY_1271。",
                signature_type
            ));
        }
    };

    Ok(tx_reference(&tx))
}

fn tx_reference(tx: &RelayerTransaction) -> String {
    if tx.transaction_hash.trim().is_empty() {
        tx.transaction_id.clone()
    } else {
        tx.transaction_hash.clone()
    }
}

fn unwrap_error(message: impl Into<String>, amount: Option<U256>) -> Json<UnwrapPusdResponse> {
    Json(UnwrapPusdResponse {
        success: false,
        message: message.into(),
        tx_hashes: vec![],
        unwrapped_amount: amount.map(format_units),
        recipient: None,
        synced_pusd_balance: None,
    })
}

pub async fn api_get_funding_info() -> Json<FundingInfo> {
    let signer = match clob_client::configured_owner_signer().await {
        Ok(signer) => signer,
        Err(e) => {
            return Json(FundingInfo {
                owner_address: String::new(),
                trading_wallet: String::new(),
                signature_type: String::new(),
                usdce_address: format_address(USDCE_ADDRESS),
                collateral_onramp: format_address(COLLATERAL_ONRAMP_ADDRESS),
                collateral_offramp: format_address(COLLATERAL_OFFRAMP_ADDRESS),
                owner_usdce_balance: 0.0,
                owner_usdce_allowance_to_onramp: 0.0,
                trading_pusd_balance: 0.0,
                trading_pusd_allowance_to_offramp: 0.0,
                error: Some(e),
            });
        }
    };
    let owner = signer.address();
    let trading_wallet = match clob_client::configured_trading_wallet_address_for_signer(owner) {
        Ok(address) => address,
        Err(e) => {
            return Json(FundingInfo {
                owner_address: format_address(owner),
                trading_wallet: String::new(),
                signature_type: configured_signature_type_label(),
                usdce_address: format_address(USDCE_ADDRESS),
                collateral_onramp: format_address(COLLATERAL_ONRAMP_ADDRESS),
                collateral_offramp: format_address(COLLATERAL_OFFRAMP_ADDRESS),
                owner_usdce_balance: 0.0,
                owner_usdce_allowance_to_onramp: 0.0,
                trading_pusd_balance: 0.0,
                trading_pusd_allowance_to_offramp: 0.0,
                error: Some(e),
            });
        }
    };

    let provider = match ProviderBuilder::new().connect(&get_rpc_url()).await {
        Ok(provider) => provider,
        Err(e) => {
            return Json(FundingInfo {
                owner_address: format_address(owner),
                trading_wallet: format_address(trading_wallet),
                signature_type: configured_signature_type_label(),
                usdce_address: format_address(USDCE_ADDRESS),
                collateral_onramp: format_address(COLLATERAL_ONRAMP_ADDRESS),
                collateral_offramp: format_address(COLLATERAL_OFFRAMP_ADDRESS),
                owner_usdce_balance: 0.0,
                owner_usdce_allowance_to_onramp: 0.0,
                trading_pusd_balance: 0.0,
                trading_pusd_allowance_to_offramp: 0.0,
                error: Some(format!("连接 RPC 失败: {e}")),
            });
        }
    };

    let usdce = IERC20::new(USDCE_ADDRESS, provider.clone());
    let pusd_address = match clob_client::configured_collateral_address() {
        Ok(address) => address,
        Err(e) => {
            return Json(FundingInfo {
                owner_address: format_address(owner),
                trading_wallet: format_address(trading_wallet),
                signature_type: configured_signature_type_label(),
                usdce_address: format_address(USDCE_ADDRESS),
                collateral_onramp: format_address(COLLATERAL_ONRAMP_ADDRESS),
                collateral_offramp: format_address(COLLATERAL_OFFRAMP_ADDRESS),
                owner_usdce_balance: 0.0,
                owner_usdce_allowance_to_onramp: 0.0,
                trading_pusd_balance: 0.0,
                trading_pusd_allowance_to_offramp: 0.0,
                error: Some(e),
            });
        }
    };
    let pusd = IERC20::new(pusd_address, provider);

    let owner_usdce = match usdce.balanceOf(owner).call().await {
        Ok(balance) => balance,
        Err(e) => {
            return Json(FundingInfo {
                owner_address: format_address(owner),
                trading_wallet: format_address(trading_wallet),
                signature_type: configured_signature_type_label(),
                usdce_address: format_address(USDCE_ADDRESS),
                collateral_onramp: format_address(COLLATERAL_ONRAMP_ADDRESS),
                collateral_offramp: format_address(COLLATERAL_OFFRAMP_ADDRESS),
                owner_usdce_balance: 0.0,
                owner_usdce_allowance_to_onramp: 0.0,
                trading_pusd_balance: 0.0,
                trading_pusd_allowance_to_offramp: 0.0,
                error: Some(format!("查询 EOA USDC.e 余额失败: {e}")),
            });
        }
    };
    let allowance = match usdce
        .allowance(owner, COLLATERAL_ONRAMP_ADDRESS)
        .call()
        .await
    {
        Ok(allowance) => allowance,
        Err(e) => {
            return Json(FundingInfo {
                owner_address: format_address(owner),
                trading_wallet: format_address(trading_wallet),
                signature_type: configured_signature_type_label(),
                usdce_address: format_address(USDCE_ADDRESS),
                collateral_onramp: format_address(COLLATERAL_ONRAMP_ADDRESS),
                collateral_offramp: format_address(COLLATERAL_OFFRAMP_ADDRESS),
                owner_usdce_balance: format_units(owner_usdce),
                owner_usdce_allowance_to_onramp: 0.0,
                trading_pusd_balance: 0.0,
                trading_pusd_allowance_to_offramp: 0.0,
                error: Some(format!("查询 Onramp allowance 失败: {e}")),
            });
        }
    };
    let trading_pusd = match pusd.balanceOf(trading_wallet).call().await {
        Ok(balance) => balance,
        Err(e) => {
            return Json(FundingInfo {
                owner_address: format_address(owner),
                trading_wallet: format_address(trading_wallet),
                signature_type: configured_signature_type_label(),
                usdce_address: format_address(USDCE_ADDRESS),
                collateral_onramp: format_address(COLLATERAL_ONRAMP_ADDRESS),
                collateral_offramp: format_address(COLLATERAL_OFFRAMP_ADDRESS),
                owner_usdce_balance: format_units(owner_usdce),
                owner_usdce_allowance_to_onramp: format_units(allowance),
                trading_pusd_balance: 0.0,
                trading_pusd_allowance_to_offramp: 0.0,
                error: Some(format!("查询交易钱包 pUSD 余额失败: {e}")),
            });
        }
    };
    let pusd_allowance_to_offramp = match pusd
        .allowance(trading_wallet, COLLATERAL_OFFRAMP_ADDRESS)
        .call()
        .await
    {
        Ok(allowance) => allowance,
        Err(e) => {
            return Json(FundingInfo {
                owner_address: format_address(owner),
                trading_wallet: format_address(trading_wallet),
                signature_type: configured_signature_type_label(),
                usdce_address: format_address(USDCE_ADDRESS),
                collateral_onramp: format_address(COLLATERAL_ONRAMP_ADDRESS),
                collateral_offramp: format_address(COLLATERAL_OFFRAMP_ADDRESS),
                owner_usdce_balance: format_units(owner_usdce),
                owner_usdce_allowance_to_onramp: format_units(allowance),
                trading_pusd_balance: format_units(trading_pusd),
                trading_pusd_allowance_to_offramp: 0.0,
                error: Some(format!("查询 Offramp allowance 失败: {e}")),
            });
        }
    };

    Json(FundingInfo {
        owner_address: format_address(owner),
        trading_wallet: format_address(trading_wallet),
        signature_type: configured_signature_type_label(),
        usdce_address: format_address(USDCE_ADDRESS),
        collateral_onramp: format_address(COLLATERAL_ONRAMP_ADDRESS),
        collateral_offramp: format_address(COLLATERAL_OFFRAMP_ADDRESS),
        owner_usdce_balance: format_units(owner_usdce),
        owner_usdce_allowance_to_onramp: format_units(allowance),
        trading_pusd_balance: format_units(trading_pusd),
        trading_pusd_allowance_to_offramp: format_units(pusd_allowance_to_offramp),
        error: None,
    })
}

pub async fn api_wrap_usdce(
    RequestJson(req): RequestJson<WrapUsdceRequest>,
) -> Json<WrapUsdceResponse> {
    let signer = match clob_client::configured_owner_signer().await {
        Ok(signer) => signer,
        Err(e) => {
            return Json(WrapUsdceResponse {
                success: false,
                message: e,
                tx_hashes: vec![],
                wrapped_amount: None,
                synced_pusd_balance: None,
            });
        }
    };
    let owner = signer.address();
    let trading_wallet = match clob_client::configured_trading_wallet_address_for_signer(owner) {
        Ok(address) => address,
        Err(e) => {
            return Json(WrapUsdceResponse {
                success: false,
                message: e,
                tx_hashes: vec![],
                wrapped_amount: None,
                synced_pusd_balance: None,
            });
        }
    };

    let provider = match ProviderBuilder::new()
        .wallet(signer)
        .connect(&get_rpc_url())
        .await
    {
        Ok(provider) => provider,
        Err(e) => {
            return Json(WrapUsdceResponse {
                success: false,
                message: format!("连接 RPC 失败: {e}"),
                tx_hashes: vec![],
                wrapped_amount: None,
                synced_pusd_balance: None,
            });
        }
    };

    let usdce = IERC20::new(USDCE_ADDRESS, provider.clone());
    let onramp = ICollateralOnramp::new(COLLATERAL_ONRAMP_ADDRESS, provider);
    let balance = match usdce.balanceOf(owner).call().await {
        Ok(balance) => balance,
        Err(e) => {
            return Json(WrapUsdceResponse {
                success: false,
                message: format!("查询 EOA USDC.e 余额失败: {e}"),
                tx_hashes: vec![],
                wrapped_amount: None,
                synced_pusd_balance: None,
            });
        }
    };

    let amount = if req.use_max {
        balance
    } else {
        match req
            .amount
            .as_deref()
            .map(usd_amount_to_base_units)
            .transpose()
        {
            Ok(Some(amount)) => amount,
            Ok(None) => {
                return Json(WrapUsdceResponse {
                    success: false,
                    message: "请输入要 wrap 的 USDC.e 数量".to_owned(),
                    tx_hashes: vec![],
                    wrapped_amount: None,
                    synced_pusd_balance: None,
                });
            }
            Err(e) => {
                return Json(WrapUsdceResponse {
                    success: false,
                    message: e,
                    tx_hashes: vec![],
                    wrapped_amount: None,
                    synced_pusd_balance: None,
                });
            }
        }
    };

    if amount == U256::ZERO {
        return Json(WrapUsdceResponse {
            success: false,
            message: "EOA USDC.e 余额为 0，无法 wrap".to_owned(),
            tx_hashes: vec![],
            wrapped_amount: None,
            synced_pusd_balance: None,
        });
    }
    if amount > balance {
        return Json(WrapUsdceResponse {
            success: false,
            message: format!(
                "EOA USDC.e 余额不足 ({:.6} < {:.6})",
                format_units(balance),
                format_units(amount)
            ),
            tx_hashes: vec![],
            wrapped_amount: Some(format_units(amount)),
            synced_pusd_balance: None,
        });
    }

    let mut tx_hashes = Vec::new();
    let allowance = match usdce
        .allowance(owner, COLLATERAL_ONRAMP_ADDRESS)
        .call()
        .await
    {
        Ok(allowance) => allowance,
        Err(e) => {
            return Json(WrapUsdceResponse {
                success: false,
                message: format!("查询 Onramp allowance 失败: {e}"),
                tx_hashes,
                wrapped_amount: Some(format_units(amount)),
                synced_pusd_balance: None,
            });
        }
    };

    if allowance < amount {
        match usdce
            .approve(COLLATERAL_ONRAMP_ADDRESS, amount)
            .send()
            .await
        {
            Ok(pending) => match pending.watch().await {
                Ok(hash) => tx_hashes.push(format!("{hash:#x}")),
                Err(e) => {
                    return Json(WrapUsdceResponse {
                        success: false,
                        message: format!("USDC.e approve Onramp 失败: {e}"),
                        tx_hashes,
                        wrapped_amount: Some(format_units(amount)),
                        synced_pusd_balance: None,
                    });
                }
            },
            Err(e) => {
                return Json(WrapUsdceResponse {
                    success: false,
                    message: format!("USDC.e approve Onramp 发送失败: {e}"),
                    tx_hashes,
                    wrapped_amount: Some(format_units(amount)),
                    synced_pusd_balance: None,
                });
            }
        }
    }

    match onramp
        .wrap(USDCE_ADDRESS, trading_wallet, amount)
        .send()
        .await
    {
        Ok(pending) => match pending.watch().await {
            Ok(hash) => tx_hashes.push(format!("{hash:#x}")),
            Err(e) => {
                return Json(WrapUsdceResponse {
                    success: false,
                    message: format!("wrap USDC.e -> pUSD 失败: {e}"),
                    tx_hashes,
                    wrapped_amount: Some(format_units(amount)),
                    synced_pusd_balance: None,
                });
            }
        },
        Err(e) => {
            return Json(WrapUsdceResponse {
                success: false,
                message: format!("wrap USDC.e -> pUSD 发送失败: {e}"),
                tx_hashes,
                wrapped_amount: Some(format_units(amount)),
                synced_pusd_balance: None,
            });
        }
    }

    clob_client::invalidate_usdc_cache().await;
    let synced_pusd_balance = match clob_client::sync_usdc_balance().await {
        Ok(balance) => balance,
        Err(e) => {
            return Json(WrapUsdceResponse {
                success: true,
                message: format!("wrap 已上链，但 CLOB pUSD 缓存同步失败: {e}"),
                tx_hashes,
                wrapped_amount: Some(format_units(amount)),
                synced_pusd_balance: None,
            });
        }
    };

    Json(WrapUsdceResponse {
        success: true,
        message: "USDC.e 已 wrap 成 pUSD 并发送到当前交易钱包".to_owned(),
        tx_hashes,
        wrapped_amount: Some(format_units(amount)),
        synced_pusd_balance,
    })
}

async fn execute_direct_unwrap(
    signer: PrivateKeySigner,
    pusd_address: Address,
    pusd_allowance_to_offramp: U256,
    recipient: Address,
    amount: U256,
) -> Result<Vec<String>, String> {
    let provider = ProviderBuilder::new()
        .wallet(signer)
        .connect(&get_rpc_url())
        .await
        .map_err(|e| format!("连接 RPC 失败: {e}"))?;

    let pusd = IERC20::new(pusd_address, provider.clone());
    let offramp = ICollateralOfframp::new(COLLATERAL_OFFRAMP_ADDRESS, provider);
    let mut tx_hashes = Vec::new();

    if pusd_allowance_to_offramp < amount {
        match pusd
            .approve(COLLATERAL_OFFRAMP_ADDRESS, amount)
            .send()
            .await
        {
            Ok(pending) => match pending.watch().await {
                Ok(hash) => tx_hashes.push(format!("{hash:#x}")),
                Err(e) => return Err(format!("pUSD approve Offramp 失败: {e}")),
            },
            Err(e) => return Err(format!("pUSD approve Offramp 发送失败: {e}")),
        }
    }

    match offramp
        .unwrap(USDCE_ADDRESS, recipient, amount)
        .send()
        .await
    {
        Ok(pending) => match pending.watch().await {
            Ok(hash) => tx_hashes.push(format!("{hash:#x}")),
            Err(e) => return Err(format!("unwrap pUSD -> USDC.e 失败: {e}")),
        },
        Err(e) => return Err(format!("unwrap pUSD -> USDC.e 发送失败: {e}")),
    }

    Ok(tx_hashes)
}

pub async fn api_unwrap_pusd(
    RequestJson(req): RequestJson<UnwrapPusdRequest>,
) -> Json<UnwrapPusdResponse> {
    let signer = match clob_client::configured_owner_signer().await {
        Ok(signer) => signer,
        Err(e) => return unwrap_error(e, None),
    };
    let owner = signer.address();
    let recipient = match req
        .recipient
        .as_deref()
        .map(str::trim)
        .filter(|raw| !raw.is_empty())
    {
        Some(raw) => match raw.parse::<Address>() {
            Ok(address) => address,
            Err(e) => return unwrap_error(format!("接收地址无效: {e}"), None),
        },
        None => owner,
    };
    let trading_wallet = match clob_client::configured_trading_wallet_address_for_signer(owner) {
        Ok(address) => address,
        Err(e) => return unwrap_error(e, None),
    };
    let signature_type = match clob_client::configured_signature_type() {
        Ok(signature_type) => signature_type,
        Err(e) => return unwrap_error(e, None),
    };
    let pusd_address = match clob_client::configured_collateral_address() {
        Ok(address) => address,
        Err(e) => return unwrap_error(e, None),
    };

    let provider = match ProviderBuilder::new().connect(&get_rpc_url()).await {
        Ok(provider) => provider,
        Err(e) => return unwrap_error(format!("连接 RPC 失败: {e}"), None),
    };
    let pusd = IERC20::new(pusd_address, provider);
    let pusd_balance = match pusd.balanceOf(trading_wallet).call().await {
        Ok(balance) => balance,
        Err(e) => return unwrap_error(format!("查询交易钱包 pUSD 余额失败: {e}"), None),
    };
    let amount = if req.use_max {
        pusd_balance
    } else {
        match req
            .amount
            .as_deref()
            .map(usd_amount_to_base_units)
            .transpose()
        {
            Ok(Some(amount)) => amount,
            Ok(None) => return unwrap_error("请输入要 unwrap 的 pUSD 数量", None),
            Err(e) => return unwrap_error(e, None),
        }
    };

    if amount == U256::ZERO {
        return unwrap_error("交易钱包 pUSD 余额为 0，无法 unwrap", None);
    }
    if amount > pusd_balance {
        return unwrap_error(
            format!(
                "交易钱包 pUSD 余额不足 ({:.6} < {:.6})",
                format_units(pusd_balance),
                format_units(amount)
            ),
            Some(amount),
        );
    }

    let pusd_allowance_to_offramp = match pusd
        .allowance(trading_wallet, COLLATERAL_OFFRAMP_ADDRESS)
        .call()
        .await
    {
        Ok(allowance) => allowance,
        Err(e) => return unwrap_error(format!("查询 Offramp allowance 失败: {e}"), Some(amount)),
    };

    let tx_hashes = if trading_wallet == owner {
        match execute_direct_unwrap(
            signer,
            pusd_address,
            pusd_allowance_to_offramp,
            recipient,
            amount,
        )
        .await
        {
            Ok(tx_hashes) => tx_hashes,
            Err(e) => return unwrap_error(e, Some(amount)),
        }
    } else {
        let calls =
            build_unwrap_relay_calls(pusd_address, pusd_allowance_to_offramp, recipient, amount);
        match submit_relayer_batch(
            &signer,
            trading_wallet,
            signature_type,
            calls,
            "Unwrap pUSD to USDC.e",
        )
        .await
        {
            Ok(tx_ref) => vec![tx_ref],
            Err(e) => return unwrap_error(e, Some(amount)),
        }
    };

    clob_client::invalidate_usdc_cache().await;
    let synced_pusd_balance = match clob_client::sync_usdc_balance().await {
        Ok(balance) => balance,
        Err(e) => {
            return Json(UnwrapPusdResponse {
                success: true,
                message: format!("unwrap 已上链，但 CLOB pUSD 缓存同步失败: {e}"),
                tx_hashes,
                unwrapped_amount: Some(format_units(amount)),
                recipient: Some(format_address(recipient)),
                synced_pusd_balance: None,
            });
        }
    };

    Json(UnwrapPusdResponse {
        success: true,
        message: "pUSD 已 unwrap 成 USDC.e 并发送到接收地址".to_owned(),
        tx_hashes,
        unwrapped_amount: Some(format_units(amount)),
        recipient: Some(format_address(recipient)),
        synced_pusd_balance,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy::primitives::U256;

    #[test]
    fn parses_usdc_amounts_to_six_decimal_base_units() {
        assert_eq!(
            usd_amount_to_base_units("1").unwrap(),
            U256::from(1_000_000_u64)
        );
        assert_eq!(
            usd_amount_to_base_units("1.234567").unwrap(),
            U256::from(1_234_567_u64)
        );
        assert_eq!(
            usd_amount_to_base_units("0.000001").unwrap(),
            U256::from(1_u64)
        );
    }

    #[test]
    fn rejects_zero_negative_and_overprecise_amounts() {
        assert!(usd_amount_to_base_units("0").is_err());
        assert!(usd_amount_to_base_units("-1").is_err());
        assert!(usd_amount_to_base_units("0.0000001").is_err());
    }

    #[test]
    fn unwrap_relay_calls_approve_then_offramp_when_allowance_is_low() {
        let pusd = address!("0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB");
        let recipient = address!("0xb6dbe48513f9ed41b2de29ee89112a52940931e1");
        let calls =
            build_unwrap_relay_calls(pusd, U256::ZERO, recipient, U256::from(1_000_000_u64));

        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].target, pusd);
        assert_eq!(calls[1].target, COLLATERAL_OFFRAMP_ADDRESS);
        assert!(calls[0].data.starts_with("0x095ea7b3"));
        assert!(calls[1].data.starts_with("0x"));
    }

    #[test]
    fn unwrap_relay_calls_skip_approve_when_offramp_allowance_covers_amount() {
        let pusd = address!("0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB");
        let recipient = address!("0xb6dbe48513f9ed41b2de29ee89112a52940931e1");
        let calls = build_unwrap_relay_calls(
            pusd,
            U256::from(2_000_000_u64),
            recipient,
            U256::from(1_000_000_u64),
        );

        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].target, COLLATERAL_OFFRAMP_ADDRESS);
    }

    #[test]
    fn safe_multisend_wraps_multi_call_unwrap_batches() {
        let pusd = address!("0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB");
        let recipient = address!("0xb6dbe48513f9ed41b2de29ee89112a52940931e1");
        let calls =
            build_unwrap_relay_calls(pusd, U256::ZERO, recipient, U256::from(1_000_000_u64));
        let safe_tx = aggregate_safe_transaction(&calls).expect("aggregates calls");

        assert_eq!(safe_tx.target, SAFE_MULTISEND_ADDRESS);
        assert_eq!(safe_tx.value, U256::ZERO);
        assert_eq!(safe_tx.operation, SAFE_OPERATION_DELEGATECALL);
        assert!(safe_tx.data.starts_with("0x8d80ff0a"));
    }
}
