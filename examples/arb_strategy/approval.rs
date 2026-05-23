//! 授权检查和执行模块

use std::borrow::Cow;
use std::str::FromStr;
use std::time::Duration;

use alloy::dyn_abi::Eip712Domain;
use alloy::hex;
use alloy::primitives::{Bytes, U256, address};
use alloy::providers::ProviderBuilder;
use alloy::signers::Signer as AlloySigner;
use alloy::sol;
use alloy::sol_types::{SolCall as _, SolStruct as _};
use axum::response::Json;
use polymarket_client_sdk_v2::clob::types::SignatureType;
use polymarket_client_sdk_v2::types::Address;
use polymarket_client_sdk_v2::{POLYGON, contract_config};
use serde::{Deserialize, Serialize};

use crate::arb_strategy::clob_client;
use crate::arb_strategy::funding::{self, RelayCall};

/// 获取 Polygon RPC URL（优先使用环境变量）
fn get_rpc_url() -> String {
    std::env::var("POLYGON_RPC_URL").unwrap_or_else(|_| "https://polygon-rpc.com".to_owned())
}

const DEFAULT_RELAYER_HOST: &str = "https://relayer-v2.polymarket.com";
const CTF_COLLATERAL_ADAPTER_ADDRESS: Address =
    address!("0xAdA100Db00Ca00073811820692005400218FcE1f");
const NEG_RISK_CTF_COLLATERAL_ADAPTER_ADDRESS: Address =
    address!("0xadA2005600Dec949baf300f4C6120000bDB6eAab");
const DEPOSIT_WALLET_FACTORY: &str = "0x00000000000Fb5C9ADea0298D729A0CB3823Cc07";
const DEPOSIT_WALLET_NAME: Option<Cow<'static, str>> = Some(Cow::Borrowed("DepositWallet"));
const DEPOSIT_WALLET_VERSION: Option<Cow<'static, str>> = Some(Cow::Borrowed("1"));
const RELAYER_APPROVAL_TIMEOUT_SECS: u64 = 90;
const RELAYER_APPROVAL_POLL_SECS: u64 = 2;
const DEPOSIT_WALLET_BATCH_DEADLINE_SECS: i64 = 600;

// ERC-20、ERC-1155 和 deposit-wallet EIP-712 batch 类型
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

    #[sol(rpc)]
    interface IERC20 {
        function approve(address spender, uint256 value) external returns (bool);
        function allowance(address owner, address spender) external view returns (uint256);
    }

    #[sol(rpc)]
    interface IERC1155 {
        function setApprovalForAll(address operator, bool approved) external;
        function isApprovedForAll(address account, address operator) external view returns (bool);
    }
}

/// Approval 状态响应
#[derive(Debug, Clone, Serialize)]
pub struct ApprovalStatus {
    pub is_approved: bool,
    pub usdc_allowance: String,
    pub ctf_approved: bool,
    pub contracts: Vec<ContractApproval>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ContractApproval {
    pub name: String,
    pub address: String,
    pub usdc_approved: bool,
    pub ctf_approved: bool,
}

/// Approve 响应
#[derive(Debug, Clone, Serialize)]
pub struct ApproveResponse {
    pub success: bool,
    pub message: String,
    pub tx_hashes: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ApprovalCall {
    target: Address,
    value: U256,
    data: String,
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

fn format_address(address: Address) -> String {
    format!("{address:#x}")
}

fn configured_relayer_host() -> String {
    std::env::var("POLYMARKET_RELAYER_HOST")
        .or_else(|_| std::env::var("RELAYER_URL"))
        .ok()
        .map(|raw| raw.trim().trim_end_matches('/').to_owned())
        .filter(|raw| !raw.is_empty())
        .unwrap_or_else(|| DEFAULT_RELAYER_HOST.to_owned())
}

fn approval_targets() -> Result<Vec<(&'static str, Address)>, String> {
    let neg_risk_config =
        contract_config(POLYGON, true).ok_or_else(|| "无法获取 neg-risk 合约配置".to_owned())?;

    let mut targets: Vec<(&'static str, Address)> = vec![
        (
            "CTF Exchange V2",
            clob_client::configured_exchange_v2_address(false)?,
        ),
        (
            "Neg Risk CTF Exchange V2",
            clob_client::configured_exchange_v2_address(true)?,
        ),
        ("CTF Collateral Adapter", CTF_COLLATERAL_ADAPTER_ADDRESS),
        (
            "Neg Risk CTF Collateral Adapter",
            NEG_RISK_CTF_COLLATERAL_ADAPTER_ADDRESS,
        ),
    ];

    if let Some(adapter) = neg_risk_config.neg_risk_adapter {
        targets.push(("Neg Risk Adapter", adapter));
    }

    Ok(targets)
}

fn build_approval_calls(
    collateral: Address,
    conditional_tokens: Address,
    targets: &[Address],
) -> Vec<ApprovalCall> {
    let mut calls = Vec::with_capacity(targets.len() * 2);

    for target in targets {
        let approve_data = IERC20::approveCall {
            spender: *target,
            value: U256::MAX,
        }
        .abi_encode();
        calls.push(ApprovalCall {
            target: collateral,
            value: U256::ZERO,
            data: hex::encode_prefixed(approve_data),
        });

        let ctf_data = IERC1155::setApprovalForAllCall {
            operator: *target,
            approved: true,
        }
        .abi_encode();
        calls.push(ApprovalCall {
            target: conditional_tokens,
            value: U256::ZERO,
            data: hex::encode_prefixed(ctf_data),
        });
    }

    calls
}

fn approval_call_to_relay_call(call: ApprovalCall) -> RelayCall {
    RelayCall {
        target: call.target,
        value: call.value,
        data: call.data,
    }
}

fn approval_call_to_wire(call: &ApprovalCall) -> DepositWalletCallWire {
    DepositWalletCallWire {
        target: format_address(call.target),
        value: call.value.to_string(),
        data: call.data.clone(),
    }
}

fn approval_call_to_eip712(call: &ApprovalCall) -> Result<Call, String> {
    let data = call.data.strip_prefix("0x").unwrap_or(call.data.as_str());
    let bytes = hex::decode(data).map_err(|e| format!("无效的 relayer calldata hex: {e}"))?;

    Ok(Call {
        target: call.target,
        value: call.value,
        data: Bytes::from(bytes),
    })
}

fn build_deposit_wallet_submit_body(
    owner: Address,
    deposit_wallet: Address,
    nonce: impl Into<String>,
    deadline: impl Into<String>,
    signature: impl Into<String>,
    calls: Vec<ApprovalCall>,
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
            calls: calls.iter().map(approval_call_to_wire).collect(),
        },
    }
}

fn relayer_auth_for_owner(owner: Address) -> Result<RelayerAuth, String> {
    let api_key = std::env::var("RELAYER_API_KEY")
        .map(|raw| raw.trim().to_owned())
        .map_err(|_| {
            "未设置 RELAYER_API_KEY，无法通过 relayer 执行 deposit wallet approval".to_owned()
        })?;
    if api_key.is_empty() {
        return Err(
            "RELAYER_API_KEY 为空，无法通过 relayer 执行 deposit wallet approval".to_owned(),
        );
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
            "RELAYER_API_KEY_ADDRESS 必须等于 owner EOA {}，当前是 {}。不要使用页面提示的 API-only address 作为 header address。",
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

async fn fetch_wallet_nonce(
    client: &reqwest::Client,
    host: &str,
    auth: &RelayerAuth,
    owner: Address,
) -> Result<String, String> {
    let url = format!("{host}/nonce?address={}&type=WALLET", format_address(owner));
    let resp = relayer_request(client, reqwest::Method::GET, url, auth)
        .send()
        .await
        .map_err(|e| format!("获取 relayer WALLET nonce 失败: {e}"))?;
    let status = resp.status();
    let text = resp
        .text()
        .await
        .map_err(|e| format!("读取 relayer nonce 响应失败: {e}"))?;
    if !status.is_success() {
        return Err(format!(
            "获取 relayer WALLET nonce 失败 HTTP {status}: {text}"
        ));
    }
    let parsed: RelayerNonceResponse = serde_json::from_str(&text)
        .map_err(|e| format!("解析 relayer nonce 响应失败: {e}; body={text}"))?;
    Ok(parsed.nonce)
}

async fn poll_relayer_transaction(
    client: &reqwest::Client,
    host: &str,
    auth: &RelayerAuth,
    transaction_id: &str,
) -> Result<RelayerTransaction, String> {
    let mut last_state = String::new();

    for _ in 0..(RELAYER_APPROVAL_TIMEOUT_SECS / RELAYER_APPROVAL_POLL_SECS) {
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

        tokio::time::sleep(Duration::from_secs(RELAYER_APPROVAL_POLL_SECS)).await;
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

async fn submit_deposit_wallet_approval_batch(
    signer: &impl AlloySigner,
    deposit_wallet: Address,
    calls: Vec<ApprovalCall>,
) -> Result<RelayerTransaction, String> {
    let owner = signer.address();
    let auth = relayer_auth_for_owner(owner)?;
    let host = configured_relayer_host();
    let client = reqwest::Client::new();
    let nonce = fetch_wallet_nonce(&client, &host, &auth, owner).await?;
    let nonce_u256 = U256::from_str(&nonce)
        .map_err(|e| format!("relayer WALLET nonce 不是有效 uint256: {e}"))?;
    let deadline_secs = chrono::Utc::now()
        .timestamp()
        .checked_add(DEPOSIT_WALLET_BATCH_DEADLINE_SECS)
        .ok_or_else(|| "计算 relayer batch deadline 溢出".to_owned())?;
    let deadline = U256::from(deadline_secs as u64);

    let eip712_calls = calls
        .iter()
        .map(approval_call_to_eip712)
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
        .map_err(|e| format!("签名 deposit wallet WALLET batch 失败: {e}"))?
        .to_string();
    let body = build_deposit_wallet_submit_body(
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
        .map_err(|e| format!("提交 relayer WALLET approval batch 失败: {e}"))?;
    let status = resp.status();
    let text = resp
        .text()
        .await
        .map_err(|e| format!("读取 relayer submit 响应失败: {e}"))?;
    if !status.is_success() {
        return Err(format!(
            "提交 relayer WALLET approval batch 失败 HTTP {status}: {text}"
        ));
    }

    let submitted: RelayerSubmitResponse = serde_json::from_str(&text)
        .map_err(|e| format!("解析 relayer submit 响应失败: {e}; body={text}"))?;
    println!(
        "🔐 relayer approval batch 已提交: {} ({})",
        submitted.transaction_id, submitted.state
    );

    poll_relayer_transaction(&client, &host, &auth, &submitted.transaction_id).await
}

/// 检查 approval 状态
pub async fn api_check_approvals() -> Json<ApprovalStatus> {
    let owner = match clob_client::configured_trading_wallet_address().await {
        Ok(address) => address,
        Err(e) => {
            return Json(ApprovalStatus {
                is_approved: false,
                usdc_allowance: "0".to_owned(),
                ctf_approved: false,
                contracts: vec![],
                error: Some(e),
            });
        }
    };

    // 连接到 Polygon
    let provider = match ProviderBuilder::new().connect(&get_rpc_url()).await {
        Ok(p) => p,
        Err(e) => {
            return Json(ApprovalStatus {
                is_approved: false,
                usdc_allowance: "0".to_owned(),
                ctf_approved: false,
                contracts: vec![],
                error: Some(format!("连接 RPC 失败: {}", e)),
            });
        }
    };

    let collateral = match clob_client::configured_collateral_address() {
        Ok(address) => address,
        Err(e) => {
            return Json(ApprovalStatus {
                is_approved: false,
                usdc_allowance: "0".to_owned(),
                ctf_approved: false,
                contracts: vec![],
                error: Some(e),
            });
        }
    };
    let usdc = IERC20::new(collateral, provider.clone());
    let conditional_tokens = match clob_client::configured_conditional_tokens_address() {
        Ok(address) => address,
        Err(e) => {
            return Json(ApprovalStatus {
                is_approved: false,
                usdc_allowance: "0".to_owned(),
                ctf_approved: false,
                contracts: vec![],
                error: Some(e),
            });
        }
    };
    let ctf = IERC1155::new(conditional_tokens, provider.clone());

    let targets = match approval_targets() {
        Ok(targets) => targets,
        Err(e) => {
            return Json(ApprovalStatus {
                is_approved: false,
                usdc_allowance: "0".to_owned(),
                ctf_approved: false,
                contracts: vec![],
                error: Some(e),
            });
        }
    };

    let mut contracts = Vec::new();
    let mut all_approved = true;

    for (name, target) in &targets {
        // 检查 pUSD allowance（字段名保留 usdc_approved 以兼容前端）
        let usdc_allowance = match usdc.allowance(owner, *target).call().await {
            Ok(a) => a,
            Err(_) => U256::ZERO,
        };
        let usdc_approved = usdc_allowance > U256::ZERO;

        // 检查 CTF approval
        let ctf_approved = match ctf.isApprovedForAll(owner, *target).call().await {
            Ok(a) => a,
            Err(_) => false,
        };

        if !usdc_approved || !ctf_approved {
            all_approved = false;
        }

        contracts.push(ContractApproval {
            name: name.to_string(),
            address: format!("{:?}", target),
            usdc_approved,
            ctf_approved,
        });
    }

    Json(ApprovalStatus {
        is_approved: all_approved,
        usdc_allowance: if all_approved {
            "MAX".to_owned()
        } else {
            "需要授权".to_owned()
        },
        ctf_approved: all_approved,
        contracts,
        error: None,
    })
}

async fn execute_deposit_wallet_approvals(
    signer: alloy::signers::local::PrivateKeySigner,
    deposit_wallet: Address,
) -> Json<ApproveResponse> {
    let targets = match approval_targets() {
        Ok(targets) => targets,
        Err(e) => {
            return Json(ApproveResponse {
                success: false,
                message: e,
                tx_hashes: vec![],
            });
        }
    };
    let target_addresses: Vec<Address> = targets.iter().map(|(_, address)| *address).collect();

    let collateral = match clob_client::configured_collateral_address() {
        Ok(address) => address,
        Err(e) => {
            return Json(ApproveResponse {
                success: false,
                message: e,
                tx_hashes: vec![],
            });
        }
    };
    let conditional_tokens = match clob_client::configured_conditional_tokens_address() {
        Ok(address) => address,
        Err(e) => {
            return Json(ApproveResponse {
                success: false,
                message: e,
                tx_hashes: vec![],
            });
        }
    };

    println!(
        "🔐 通过 relayer 执行 deposit wallet approvals，owner: {}, deposit wallet: {}",
        format_address(signer.address()),
        format_address(deposit_wallet)
    );
    let calls = build_approval_calls(collateral, conditional_tokens, &target_addresses);
    let tx = match submit_deposit_wallet_approval_batch(&signer, deposit_wallet, calls).await {
        Ok(tx) => tx,
        Err(e) => {
            return Json(ApproveResponse {
                success: false,
                message: e,
                tx_hashes: vec![],
            });
        }
    };

    clob_client::invalidate_usdc_cache().await;
    let sync_note = match clob_client::sync_usdc_balance().await {
        Ok(Some(balance)) => format!("CLOB pUSD 余额缓存已同步: {:.4}", balance),
        Ok(None) => "CLOB pUSD 余额缓存未返回余额".to_owned(),
        Err(e) => format!("approval 已确认，但 CLOB pUSD 缓存同步失败: {e}"),
    };

    let tx_ref = if tx.transaction_hash.trim().is_empty() {
        tx.transaction_id.clone()
    } else {
        tx.transaction_hash.clone()
    };

    Json(ApproveResponse {
        success: true,
        message: format!(
            "deposit wallet approval 已通过 relayer 确认，{} 个合约已授权。{}",
            targets.len(),
            sync_note
        ),
        tx_hashes: vec![tx_ref],
    })
}

async fn execute_safe_wallet_approvals(
    signer: alloy::signers::local::PrivateKeySigner,
    safe_wallet: Address,
    signature_type: SignatureType,
) -> Json<ApproveResponse> {
    let targets = match approval_targets() {
        Ok(targets) => targets,
        Err(e) => {
            return Json(ApproveResponse {
                success: false,
                message: e,
                tx_hashes: vec![],
            });
        }
    };
    let target_addresses: Vec<Address> = targets.iter().map(|(_, address)| *address).collect();

    let collateral = match clob_client::configured_collateral_address() {
        Ok(address) => address,
        Err(e) => {
            return Json(ApproveResponse {
                success: false,
                message: e,
                tx_hashes: vec![],
            });
        }
    };
    let conditional_tokens = match clob_client::configured_conditional_tokens_address() {
        Ok(address) => address,
        Err(e) => {
            return Json(ApproveResponse {
                success: false,
                message: e,
                tx_hashes: vec![],
            });
        }
    };

    println!(
        "🔐 通过 relayer 执行 Safe approvals，owner: {}, safe wallet: {}",
        format_address(signer.address()),
        format_address(safe_wallet)
    );
    let calls = build_approval_calls(collateral, conditional_tokens, &target_addresses)
        .into_iter()
        .map(approval_call_to_relay_call)
        .collect();
    let tx_ref = match funding::submit_relayer_batch(
        &signer,
        safe_wallet,
        signature_type,
        calls,
        "Approve Polymarket trading contracts",
    )
    .await
    {
        Ok(tx_ref) => tx_ref,
        Err(e) => {
            return Json(ApproveResponse {
                success: false,
                message: e,
                tx_hashes: vec![],
            });
        }
    };

    clob_client::invalidate_usdc_cache().await;
    let sync_note = match clob_client::sync_usdc_balance().await {
        Ok(Some(balance)) => format!("CLOB pUSD 余额缓存已同步: {:.4}", balance),
        Ok(None) => "CLOB pUSD 余额缓存未返回余额".to_owned(),
        Err(e) => format!("approval 已确认，但 CLOB pUSD 缓存同步失败: {e}"),
    };

    Json(ApproveResponse {
        success: true,
        message: format!(
            "Safe approval 已通过 relayer 确认，{} 个合约已授权。{}",
            targets.len(),
            sync_note
        ),
        tx_hashes: vec![tx_ref],
    })
}

/// 执行一键 approve
pub async fn api_execute_approvals() -> Json<ApproveResponse> {
    let signer = match clob_client::configured_owner_signer().await {
        Ok(signer) => signer,
        Err(e) => {
            return Json(ApproveResponse {
                success: false,
                message: e,
                tx_hashes: vec![],
            });
        }
    };

    let signature_type = match clob_client::configured_signature_type() {
        Ok(signature_type) => signature_type,
        Err(e) => {
            return Json(ApproveResponse {
                success: false,
                message: e,
                tx_hashes: vec![],
            });
        }
    };
    let owner = signer.address();
    let trading_wallet = match clob_client::configured_trading_wallet_address_for_signer(owner) {
        Ok(address) => address,
        Err(e) => {
            return Json(ApproveResponse {
                success: false,
                message: e,
                tx_hashes: vec![],
            });
        }
    };

    if matches!(signature_type, SignatureType::Poly1271) {
        return execute_deposit_wallet_approvals(signer, trading_wallet).await;
    }
    if matches!(signature_type, SignatureType::GnosisSafe) && trading_wallet != owner {
        return execute_safe_wallet_approvals(signer, trading_wallet, signature_type).await;
    }

    if trading_wallet != owner {
        return Json(ApproveResponse {
            success: false,
            message: format!(
                "approve 需要从 trading wallet 发起；当前模式是 {:?}，trading wallet 是 {}，owner EOA 是 {}。当前已接入 GNOSIS_SAFE 和 POLY_1271 relayer approval；其他模式需手动从 trading wallet 发起。",
                signature_type,
                format_address(trading_wallet),
                format_address(owner)
            ),
            tx_hashes: vec![],
        });
    }

    println!("🔐 执行 Approvals，地址: {:?}", owner);

    // 连接到 Polygon
    let provider = match ProviderBuilder::new()
        .wallet(signer.clone())
        .connect(&get_rpc_url())
        .await
    {
        Ok(p) => p,
        Err(e) => {
            return Json(ApproveResponse {
                success: false,
                message: format!("连接 RPC 失败: {}", e),
                tx_hashes: vec![],
            });
        }
    };

    let collateral = match clob_client::configured_collateral_address() {
        Ok(address) => address,
        Err(e) => {
            return Json(ApproveResponse {
                success: false,
                message: e,
                tx_hashes: vec![],
            });
        }
    };
    let usdc = IERC20::new(collateral, provider.clone());
    let conditional_tokens = match clob_client::configured_conditional_tokens_address() {
        Ok(address) => address,
        Err(e) => {
            return Json(ApproveResponse {
                success: false,
                message: e,
                tx_hashes: vec![],
            });
        }
    };
    let ctf = IERC1155::new(conditional_tokens, provider.clone());

    let targets = match approval_targets() {
        Ok(targets) => targets,
        Err(e) => {
            return Json(ApproveResponse {
                success: false,
                message: e,
                tx_hashes: vec![],
            });
        }
    };

    let mut tx_hashes = Vec::new();
    let mut errors = Vec::new();

    for (name, target) in &targets {
        println!("📝 Approving {} ({:?})...", name, target);

        // pUSD approve
        match usdc.approve(*target, U256::MAX).send().await {
            Ok(pending) => match pending.watch().await {
                Ok(receipt) => {
                    let hash = format!("{:?}", receipt);
                    println!("  ✅ pUSD approve tx: {}", hash);
                    tx_hashes.push(hash);
                }
                Err(e) => {
                    let err = format!("{} pUSD approve 失败: {}", name, e);
                    println!("  ❌ {}", err);
                    errors.push(err);
                }
            },
            Err(e) => {
                let err = format!("{} pUSD approve 发送失败: {}", name, e);
                println!("  ❌ {}", err);
                errors.push(err);
            }
        }

        // CTF setApprovalForAll
        match ctf.setApprovalForAll(*target, true).send().await {
            Ok(pending) => match pending.watch().await {
                Ok(receipt) => {
                    let hash = format!("{:?}", receipt);
                    println!("  ✅ CTF setApprovalForAll tx: {}", hash);
                    tx_hashes.push(hash);
                }
                Err(e) => {
                    let err = format!("{} CTF approval 失败: {}", name, e);
                    println!("  ❌ {}", err);
                    errors.push(err);
                }
            },
            Err(e) => {
                let err = format!("{} CTF approval 发送失败: {}", name, e);
                println!("  ❌ {}", err);
                errors.push(err);
            }
        }
    }

    if errors.is_empty() {
        Json(ApproveResponse {
            success: true,
            message: format!("成功完成 {} 个合约的 approval", targets.len()),
            tx_hashes,
        })
    } else {
        Json(ApproveResponse {
            success: false,
            message: format!("部分 approval 失败: {}", errors.join("; ")),
            tx_hashes,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy::primitives::address;

    #[test]
    fn deposit_wallet_approval_calls_target_pusd_and_ctf() {
        let collateral = address!("0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB");
        let ctf = address!("0x4D97DCd97eC945f40cF65F87097ACe5EA0476045");
        let exchange = address!("0xE111180000d2663C0091e4f400237545B87B996B");

        let calls = build_approval_calls(collateral, ctf, &[exchange]);

        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].target, collateral);
        assert!(calls[0].data.starts_with("0x095ea7b3"));
        assert_eq!(calls[1].target, ctf);
        assert!(calls[1].data.starts_with("0xa22cb465"));
    }

    #[test]
    fn deposit_wallet_submit_body_uses_wallet_batch_wire_shape() {
        let owner = address!("0xb6dbe48513f9ed41b2de29ee89112a52940931e1");
        let deposit_wallet = address!("0x58ca52ebe0dadfdf531cde7062e76746de4db1eb");
        let p_usd = address!("0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB");
        let exchange = address!("0xE111180000d2663C0091e4f400237545B87B996B");

        let calls = build_approval_calls(
            p_usd,
            address!("0x4D97DCd97eC945f40cF65F87097ACe5EA0476045"),
            &[exchange],
        );
        let body = build_deposit_wallet_submit_body(
            owner,
            deposit_wallet,
            "7",
            "1760000000",
            "0x1234",
            calls,
        );
        let json = serde_json::to_value(&body).expect("serializes relayer submit body");

        assert_eq!(json["type"], "WALLET");
        assert_eq!(json["from"], format!("{owner:#x}"));
        assert_eq!(json["to"], DEPOSIT_WALLET_FACTORY);
        assert_eq!(json["nonce"], "7");
        assert_eq!(json["signature"], "0x1234");
        assert_eq!(
            json["depositWalletParams"]["depositWallet"],
            format!("{deposit_wallet:#x}")
        );
        assert_eq!(json["depositWalletParams"]["deadline"], "1760000000");
        assert_eq!(
            json["depositWalletParams"]["calls"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
    }
}
