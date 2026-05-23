//! 钱包相关功能模块

use alloy::primitives::{FixedBytes, U256, address};
use alloy::providers::{Provider, ProviderBuilder}; // 🔧 导入 Provider trait
use alloy::signers::local::PrivateKeySigner;
use alloy::sol;
use alloy::sol_types::SolCall as _;
use axum::{extract::State, response::Json};
use polymarket_client_sdk_v2::clob::types::SignatureType;
use polymarket_client_sdk_v2::data::Client as DataClient;
use polymarket_client_sdk_v2::data::types::request::PositionsRequest;
use polymarket_client_sdk_v2::data::types::response::Position;
use polymarket_client_sdk_v2::types::Address;
use rust_decimal::Decimal;
use std::str::FromStr;
use std::sync::Arc;

use crate::arb_strategy::clob_client;
use crate::arb_strategy::funding::{self, RelayCall};
use crate::arb_strategy::market::query_usdc_balance;
use crate::arb_strategy::state::AppState;
use crate::arb_strategy::types::{RedeemResponse, RedeemablePosition, WalletInfo};

// 🔧 最低 Gas 费要求（0.01 MATIC）
const MIN_MATIC_FOR_GAS: f64 = 0.01;
const CTF_COLLATERAL_ADAPTER_ADDRESS: Address =
    address!("0xAdA100Db00Ca00073811820692005400218FcE1f");
const NEG_RISK_CTF_COLLATERAL_ADAPTER_ADDRESS: Address =
    address!("0xadA2005600Dec949baf300f4C6120000bDB6eAab");

/// 查询钱包 MATIC 余额（用于 Gas 费）
pub async fn query_matic_balance(address: &str) -> Result<f64, String> {
    let rpc_url =
        std::env::var("POLYGON_RPC_URL").unwrap_or_else(|_| "https://polygon-rpc.com".to_owned());

    let provider = ProviderBuilder::new()
        .connect(&rpc_url)
        .await
        .map_err(|e| format!("连接 RPC 失败: {}", e))?;

    let addr: Address = address.parse().map_err(|e| format!("无效的地址: {}", e))?;

    let balance = provider
        .get_balance(addr)
        .await
        .map_err(|e| format!("查询余额失败: {}", e))?;

    // 转换为 MATIC（18 位小数）
    let matic = balance.to_string().parse::<f64>().unwrap_or(0.0) / 1e18;
    Ok(matic)
}

// Conditional Tokens 合约接口
sol! {
    #[sol(rpc)]
    interface IConditionalTokens {
        function redeemPositions(
            address collateralToken,
            bytes32 parentCollectionId,
            bytes32 conditionId,
            uint256[] indexSets
        ) external;
    }
}

/// 获取钱包信息 API
pub async fn api_get_wallet(State(state): State<Arc<AppState>>) -> Json<WalletInfo> {
    let trading_address = match clob_client::configured_trading_wallet_address().await {
        Ok(address) => address,
        Err(e) => {
            return Json(WalletInfo {
                address: String::new(),
                owner_address: None,
                signature_type: None,
                is_api_only_address: false,
                funding_note: None,
                order_executor: clob_client::order_executor_label().to_owned(),
                usdc_balance: 0.0,
                is_configured: false,
                error: Some(e),
            });
        }
    };

    let address = format!("{:?}", trading_address);
    let owner_address = clob_client::configured_owner_signer()
        .await
        .ok()
        .map(|signer| format!("{:?}", signer.address()));
    let signature_type = clob_client::configured_signature_type().ok();
    let is_api_only_address = !matches!(signature_type, Some(SignatureType::Eoa));
    let signature_type_label = signature_type.map(|signature_type| match signature_type {
        SignatureType::Eoa => "EOA".to_owned(),
        SignatureType::Proxy => "PROXY".to_owned(),
        SignatureType::GnosisSafe => "GNOSIS_SAFE".to_owned(),
        SignatureType::Poly1271 => "POLY_1271".to_owned(),
        _ => format!("{signature_type:?}"),
    });
    let funding_note = if is_api_only_address {
        Some(
            "不要直接向交易钱包转账；请通过 Polymarket 官网或 Bridge 入金，V2 交易使用 pUSD。"
                .to_owned(),
        )
    } else {
        None
    };

    // 更新存储的钱包地址
    {
        let mut wallet = state.wallet_address.write().await;
        *wallet = Some(address.clone());
    }

    // 查询 v2 collateral 余额（pUSD；字段名沿用 usdc_balance 以兼容 UI）
    let usdc_balance = match query_usdc_balance(&address).await {
        Ok(balance) => balance,
        Err(e) => {
            return Json(WalletInfo {
                address,
                owner_address,
                signature_type: signature_type_label,
                is_api_only_address,
                funding_note,
                order_executor: clob_client::order_executor_label().to_owned(),
                usdc_balance: 0.0,
                is_configured: true,
                error: Some(format!("查询余额失败: {}", e)),
            });
        }
    };

    Json(WalletInfo {
        address,
        owner_address,
        signature_type: signature_type_label,
        is_api_only_address,
        funding_note,
        order_executor: clob_client::order_executor_label().to_owned(),
        usdc_balance,
        is_configured: true,
        error: None,
    })
}

/// 获取可 redeem 的 positions
pub async fn api_get_redeemable() -> Json<serde_json::Value> {
    let address = match clob_client::configured_trading_wallet_address().await {
        Ok(address) => address,
        Err(e) => {
            return Json(serde_json::json!({
                "error": e,
                "positions": []
            }));
        }
    };

    // 创建 Data API 客户端
    let data_client = DataClient::default();

    // 查询 redeemable positions
    let request = PositionsRequest::builder()
        .user(address)
        .redeemable(true)
        .build();

    match data_client.positions(&request).await {
        Ok(positions) => {
            let redeemable: Vec<RedeemablePosition> = positions
                .iter()
                .map(|p| RedeemablePosition {
                    asset: p.asset.to_string(),
                    condition_id: format!("{:#x}", p.condition_id),
                    size: p.size.to_string().parse().unwrap_or(0.0),
                    title: p.title.clone(),
                    outcome: p.outcome.clone(),
                    outcome_index: p.outcome_index,
                    current_value: p.current_value.to_string().parse().unwrap_or(0.0),
                    event_slug: p.event_slug.clone(),
                })
                .collect();

            let total_value: f64 = redeemable.iter().map(|p| p.current_value).sum();

            Json(serde_json::json!({
                "positions": redeemable,
                "total_value": total_value,
                "count": redeemable.len()
            }))
        }
        Err(e) => Json(serde_json::json!({
            "error": format!("查询 positions 失败: {}", e),
            "positions": []
        })),
    }
}

async fn query_redeemable_positions(address: Address) -> Result<Vec<Position>, String> {
    let data_client = DataClient::default();
    let request = PositionsRequest::builder()
        .user(address)
        .redeemable(true)
        .size_threshold(Decimal::ZERO)
        .build();

    data_client
        .positions(&request)
        .await
        .map_err(|e| format!("查询 positions 失败: {}", e))
}

fn total_redeem_value(positions: &[Position]) -> f64 {
    positions
        .iter()
        .map(|p| p.current_value.to_string().parse::<f64>().unwrap_or(0.0))
        .sum()
}

fn redeem_index_set(outcome_index: i32) -> Result<U256, String> {
    if !(0..256).contains(&outcome_index) {
        return Err(format!("无效 outcome_index: {}", outcome_index));
    }
    Ok(U256::from(1u8) << (outcome_index as usize))
}

fn build_redeem_relay_call(
    collateral: Address,
    redeem_target: Address,
    position: &Position,
) -> Result<RelayCall, String> {
    let data = IConditionalTokens::redeemPositionsCall {
        collateralToken: collateral,
        parentCollectionId: FixedBytes::<32>::ZERO,
        conditionId: position.condition_id,
        indexSets: vec![redeem_index_set(position.outcome_index)?],
    }
    .abi_encode();

    Ok(RelayCall {
        target: redeem_target,
        value: U256::ZERO,
        data: funding::encode_relay_call_data(data),
    })
}

struct RedeemExecutionResult {
    redeemed_count: usize,
    tx_refs: Vec<String>,
    errors: Vec<String>,
}

async fn execute_direct_redeems(
    signer: &PrivateKeySigner,
    positions: &[Position],
) -> Result<RedeemExecutionResult, String> {
    let owner = signer.address();
    let owner_str = format!("{:?}", owner);
    match query_matic_balance(&owner_str).await {
        Ok(matic) => {
            if matic < MIN_MATIC_FOR_GAS {
                return Err(format!(
                    "MATIC 余额不足: {:.4} < {:.4}，无法支付 Gas 费。请先向钱包转入 MATIC: {}",
                    matic, MIN_MATIC_FOR_GAS, owner_str
                ));
            }
        }
        Err(e) => {
            println!("   ⚠️ 无法检查 MATIC 余额: {}，继续尝试 redeem", e);
        }
    }

    let collateral = clob_client::configured_collateral_address()?;
    let rpc_url =
        std::env::var("POLYGON_RPC_URL").unwrap_or_else(|_| "https://polygon-rpc.com".to_owned());
    let provider = ProviderBuilder::new()
        .wallet(signer.clone())
        .connect(&rpc_url)
        .await
        .map_err(|e| format!("连接 RPC 失败: {}", e))?;
    let ctf_redeemer = IConditionalTokens::new(CTF_COLLATERAL_ADAPTER_ADDRESS, provider.clone());
    let neg_risk_redeemer =
        IConditionalTokens::new(NEG_RISK_CTF_COLLATERAL_ADAPTER_ADDRESS, provider.clone());

    let mut redeemed_count = 0;
    let mut tx_refs = Vec::new();
    let mut errors = Vec::new();

    for position in positions {
        let index_set = match redeem_index_set(position.outcome_index) {
            Ok(index_set) => index_set,
            Err(e) => {
                errors.push(format!("{} - {}", position.title, e));
                continue;
            }
        };

        println!(
            "📌 Redeem: {} {} (condition: {:#x}, index_set: {})",
            position.title, position.outcome, position.condition_id, index_set
        );

        let redeemer = if position.negative_risk {
            &neg_risk_redeemer
        } else {
            &ctf_redeemer
        };

        match redeemer
            .redeemPositions(
                collateral,
                FixedBytes::<32>::ZERO,
                position.condition_id,
                vec![index_set],
            )
            .send()
            .await
        {
            Ok(pending) => match pending.watch().await {
                Ok(receipt) => {
                    println!("  ✅ Redeem 成功: {:?}", receipt);
                    tx_refs.push(format!("{receipt:#x}"));
                    redeemed_count += 1;
                }
                Err(e) => {
                    let err = format!("Redeem 交易失败: {} - {}", position.title, e);
                    println!("  ❌ {}", err);
                    errors.push(err);
                }
            },
            Err(e) => {
                let err = format!("Redeem 发送失败: {} - {}", position.title, e);
                println!("  ❌ {}", err);
                errors.push(err);
            }
        }
    }

    Ok(RedeemExecutionResult {
        redeemed_count,
        tx_refs,
        errors,
    })
}

async fn execute_relayer_redeems(
    signer: &PrivateKeySigner,
    trading_wallet: Address,
    signature_type: SignatureType,
    positions: &[Position],
) -> Result<RedeemExecutionResult, String> {
    let collateral = clob_client::configured_collateral_address()?;
    let calls = positions
        .iter()
        .map(|position| {
            let redeem_target = if position.negative_risk {
                NEG_RISK_CTF_COLLATERAL_ADAPTER_ADDRESS
            } else {
                CTF_COLLATERAL_ADAPTER_ADDRESS
            };
            build_redeem_relay_call(collateral, redeem_target, position)
        })
        .collect::<Result<Vec<_>, _>>()?;

    let tx_ref = funding::submit_relayer_batch(
        signer,
        trading_wallet,
        signature_type,
        calls,
        "Redeem CTF positions",
    )
    .await?;

    Ok(RedeemExecutionResult {
        redeemed_count: positions.len(),
        tx_refs: vec![tx_ref],
        errors: Vec::new(),
    })
}

async fn execute_redeems_for_config(
    signer: &PrivateKeySigner,
    trading_wallet: Address,
    signature_type: SignatureType,
    positions: &[Position],
) -> Result<RedeemExecutionResult, String> {
    if trading_wallet == signer.address() {
        execute_direct_redeems(signer, positions).await
    } else {
        execute_relayer_redeems(signer, trading_wallet, signature_type, positions).await
    }
}

/// 执行一键 redeem（链上交易）
pub async fn api_redeem_all() -> Json<RedeemResponse> {
    let signer = match clob_client::configured_owner_signer().await {
        Ok(signer) => signer,
        Err(e) => {
            return Json(RedeemResponse {
                success: false,
                message: e,
                redeemed_count: 0,
                total_value: 0.0,
            });
        }
    };
    let owner = signer.address();
    let trading_wallet = match clob_client::configured_trading_wallet_address_for_signer(owner) {
        Ok(address) => address,
        Err(e) => {
            return Json(RedeemResponse {
                success: false,
                message: e,
                redeemed_count: 0,
                total_value: 0.0,
            });
        }
    };
    let signature_type = match clob_client::configured_signature_type() {
        Ok(signature_type) => signature_type,
        Err(e) => {
            return Json(RedeemResponse {
                success: false,
                message: e,
                redeemed_count: 0,
                total_value: 0.0,
            });
        }
    };

    let positions = match query_redeemable_positions(trading_wallet).await {
        Ok(positions) => positions,
        Err(e) => {
            return Json(RedeemResponse {
                success: false,
                message: e,
                redeemed_count: 0,
                total_value: 0.0,
            });
        }
    };

    if positions.is_empty() {
        return Json(RedeemResponse {
            success: true,
            message: "没有可 redeem 的 positions".to_owned(),
            redeemed_count: 0,
            total_value: 0.0,
        });
    }

    let total_value = total_redeem_value(&positions);
    let result =
        match execute_redeems_for_config(&signer, trading_wallet, signature_type, &positions).await
        {
            Ok(result) => result,
            Err(e) => {
                return Json(RedeemResponse {
                    success: false,
                    message: e,
                    redeemed_count: 0,
                    total_value,
                });
            }
        };
    if result.redeemed_count > 0 {
        clob_client::invalidate_usdc_cache().await;
    }

    if result.errors.is_empty() {
        let tx_note = if result.tx_refs.is_empty() {
            String::new()
        } else {
            format!("，tx: {}", result.tx_refs.join(", "))
        };
        Json(RedeemResponse {
            success: true,
            message: format!(
                "成功 redeem {} 个 positions，总价值 ${:.2}{}",
                result.redeemed_count, total_value, tx_note
            ),
            redeemed_count: result.redeemed_count,
            total_value,
        })
    } else {
        Json(RedeemResponse {
            success: result.redeemed_count > 0,
            message: format!(
                "Redeem {} 个成功，{} 个失败: {}",
                result.redeemed_count,
                result.errors.len(),
                result.errors.join("; ")
            ),
            redeemed_count: result.redeemed_count,
            total_value,
        })
    }
}

/// 自动检查并 redeem（策略循环中调用）
/// 返回 (有仓位数, 已 redeem 数, 总价值)
pub async fn auto_check_and_redeem() -> (usize, usize, f64) {
    let signer = match clob_client::configured_owner_signer().await {
        Ok(signer) => signer,
        Err(e) => {
            println!("⚠️ Redeem 检查: {}", e);
            return (0, 0, 0.0);
        }
    };
    let owner = signer.address();
    let trading_wallet = match clob_client::configured_trading_wallet_address_for_signer(owner) {
        Ok(address) => address,
        Err(e) => {
            println!("⚠️ Redeem 检查: {}", e);
            return (0, 0, 0.0);
        }
    };
    let signature_type = match clob_client::configured_signature_type() {
        Ok(signature_type) => signature_type,
        Err(e) => {
            println!("⚠️ Redeem 检查: {}", e);
            return (0, 0, 0.0);
        }
    };

    let positions = match query_redeemable_positions(trading_wallet).await {
        Ok(positions) => positions,
        Err(e) => {
            println!("⚠️ Redeem 检查: {}", e);
            return (0, 0, 0.0);
        }
    };

    if positions.is_empty() {
        println!("✅ Redeem 检查: 没有可 redeem 的仓位");
        return (0, 0, 0.0);
    }

    let total_value = total_redeem_value(&positions);
    let position_count = positions.len();

    println!(
        "💰 Redeem 检查: 发现 {} 个可 redeem 的仓位，总价值 ${:.2}",
        position_count, total_value
    );
    for position in &positions {
        println!(
            "   📌 {} {} - ${:.2}",
            position.title,
            position.outcome,
            position
                .current_value
                .to_string()
                .parse::<f64>()
                .unwrap_or(0.0)
        );
    }

    let result =
        match execute_redeems_for_config(&signer, trading_wallet, signature_type, &positions).await
        {
            Ok(result) => result,
            Err(e) => {
                println!("   ❌ 自动 Redeem 失败: {}", e);
                return (position_count, 0, total_value);
            }
        };

    if result.redeemed_count > 0 {
        clob_client::invalidate_usdc_cache().await;
        if result.tx_refs.is_empty() {
            println!(
                "✅ 自动 Redeem 完成: {}/{} 成功",
                result.redeemed_count, position_count
            );
        } else {
            println!(
                "✅ 自动 Redeem 完成: {}/{} 成功，tx: {}",
                result.redeemed_count,
                position_count,
                result.tx_refs.join(", ")
            );
        }
    }
    if !result.errors.is_empty() {
        println!("   ⚠️ 自动 Redeem 部分失败: {}", result.errors.join("; "));
    }

    (position_count, result.redeemed_count, total_value)
}

/// 从 Data API 拉取持仓并写入缓存，同时通过 CLOB REST 获取每个 asset 的实时盘口价格
pub async fn refresh_positions_cache(state: &Arc<AppState>) {
    use crate::arb_strategy::types::PositionInfo;
    use polymarket_client_sdk_v2::clob::types::request::OrderBookSummaryRequest;

    let address = match clob_client::configured_trading_wallet_address().await {
        Ok(address) => address,
        Err(_) => return,
    };
    let data_client = DataClient::default();
    let request = PositionsRequest::builder().user(address).build();

    if let Ok(positions) = data_client.positions(&request).await {
        let mut all_positions: Vec<PositionInfo> = positions
            .iter()
            .map(|p| PositionInfo {
                asset: p.asset.to_string(),
                condition_id: format!("{:#x}", p.condition_id),
                title: p.title.clone(),
                outcome: p.outcome.clone(),
                outcome_index: p.outcome_index,
                size: p.size.to_string().parse().unwrap_or(0.0),
                avg_price: p.avg_price.to_string().parse().unwrap_or(0.0),
                cur_price: p.cur_price.to_string().parse().unwrap_or(0.0),
                initial_value: p.initial_value.to_string().parse().unwrap_or(0.0),
                current_value: p.current_value.to_string().parse().unwrap_or(0.0),
                pnl: p.cash_pnl.to_string().parse().unwrap_or(0.0),
                pnl_pct: p.percent_pnl.to_string().parse().unwrap_or(0.0),
                redeemable: p.redeemable,
                event_slug: p.event_slug.clone(),
            })
            .collect();

        // 已结算可 redeem 的持仓直接标记 $1，无需查盘口
        for pos in all_positions.iter_mut() {
            if pos.redeemable {
                pos.cur_price = 1.0;
                pos.current_value = pos.size;
                pos.pnl = pos.current_value - pos.initial_value;
                pos.pnl_pct = if pos.initial_value > 0.0 {
                    pos.pnl / pos.initial_value * 100.0
                } else {
                    0.0
                };
            }
        }

        // 未结算的活跃持仓：批量查询 CLOB 盘口 best_ask 作为实时现价
        let active_positions: Vec<usize> = all_positions
            .iter()
            .enumerate()
            .filter(|(_, p)| !p.redeemable)
            .map(|(i, _)| i)
            .collect();

        if !active_positions.is_empty() {
            let clob_host = crate::arb_strategy::clob_client::configured_clob_host();
            if let Ok(clob) = polymarket_client_sdk_v2::clob::Client::new(
                &clob_host,
                polymarket_client_sdk_v2::clob::Config::default(),
            ) {
                let reqs: Vec<OrderBookSummaryRequest> = active_positions
                    .iter()
                    .map(|&i| {
                        let token_u256 = all_positions[i].asset.parse::<U256>().unwrap_or_default();
                        OrderBookSummaryRequest::builder()
                            .token_id(token_u256)
                            .build()
                    })
                    .collect();
                if let Ok(books) = clob.order_books(&reqs).await {
                    let mut bid_map: std::collections::HashMap<String, f64> =
                        std::collections::HashMap::new();
                    for ob in books {
                        if let Some(top) = ob.bids.first() {
                            let bid: f64 = top.price.to_string().parse().unwrap_or(0.0);
                            if bid > 0.0 {
                                bid_map.insert(ob.asset_id.to_string(), bid);
                            }
                        }
                    }
                    for &i in &active_positions {
                        if let Some(&bid) = bid_map.get(&all_positions[i].asset) {
                            all_positions[i].cur_price = bid;
                            all_positions[i].current_value = all_positions[i].size * bid;
                            all_positions[i].pnl =
                                all_positions[i].current_value - all_positions[i].initial_value;
                            all_positions[i].pnl_pct = if all_positions[i].initial_value > 0.0 {
                                all_positions[i].pnl / all_positions[i].initial_value * 100.0
                            } else {
                                0.0
                            };
                        }
                    }
                }
            }
        }

        *state.all_positions_cache.write().await = all_positions;
        state.all_positions_cache_ts.store(
            chrono::Utc::now().timestamp(),
            std::sync::atomic::Ordering::Relaxed,
        );
    }
}

/// 获取所有持仓（从缓存读取，实时查 CLOB best_ask 作为现价）
///
/// 价格来源优先级：
/// - 买入价 (avg_price): Data API 链上成交均价（最权威）
/// - 现价 (cur_price): ① WS best_ask（当前窗口，秒级） → ② CLOB REST best_ask（过去窗口，实时查）
/// - 已结算 (redeemable): 固定 $1
pub async fn api_get_all_positions(State(state): State<Arc<AppState>>) -> Json<serde_json::Value> {
    use crate::arb_strategy::types::PositionInfo;
    use polymarket_client_sdk_v2::clob::types::request::OrderBookSummaryRequest;

    let cached = state.all_positions_cache.read().await.clone();
    if cached.is_empty() {
        let cache_ts = state
            .all_positions_cache_ts
            .load(std::sync::atomic::Ordering::Relaxed);
        if cache_ts == 0 {
            return Json(serde_json::json!({
                "positions": [],
                "total_value": 0.0,
                "total_pnl": 0.0,
                "count": 0,
                "redeemable_count": 0,
                "cache_age": -1
            }));
        }
    }

    // 构建 token_id -> (token_name, side, is_5m) 映射
    let mut token_id_map: std::collections::HashMap<String, (String, String, bool)> =
        std::collections::HashMap::new();
    {
        let markets = state.markets.read().await;
        for (token_name, market) in markets.iter() {
            token_id_map.insert(
                market.up_token_id.clone(),
                (token_name.clone(), "UP".to_string(), false),
            );
            token_id_map.insert(
                market.down_token_id.clone(),
                (token_name.clone(), "DOWN".to_string(), false),
            );
        }
    }
    {
        let markets_5m = state.markets_5m.read().await;
        for (token_name, market) in markets_5m.iter() {
            token_id_map.insert(
                market.up_token_id.clone(),
                (token_name.clone(), "UP".to_string(), true),
            );
            token_id_map.insert(
                market.down_token_id.clone(),
                (token_name.clone(), "DOWN".to_string(), true),
            );
        }
    }

    // WS 盘口（当前窗口的实时数据）
    let orderbook_15m = state.latest_orderbook.read().await;
    let orderbook_5m = state.latest_orderbook_5m.read().await;

    let mut all_positions: Vec<PositionInfo> = cached.clone();

    // 第一步：当前窗口持仓用 WS best_ask 覆盖；标记需要 CLOB 实时查的
    let mut needs_clob: Vec<usize> = Vec::new();
    for (i, pos) in all_positions.iter_mut().enumerate() {
        if pos.redeemable {
            pos.cur_price = 1.0;
            pos.current_value = pos.size;
            continue;
        }

        let mut got_ws = false;
        if let Some((token_name, side, is_5m)) = token_id_map.get(&pos.asset) {
            let primary = if *is_5m {
                &orderbook_5m
            } else {
                &orderbook_15m
            };
            let fallback = if *is_5m {
                &orderbook_15m
            } else {
                &orderbook_5m
            };
            let ws_bid = primary
                .get(token_name)
                .and_then(|books| books.get(side))
                .and_then(|b| b.best_bid)
                .or_else(|| {
                    fallback
                        .get(token_name)
                        .and_then(|books| books.get(side))
                        .and_then(|b| b.best_bid)
                });
            if let Some(bid) = ws_bid {
                pos.cur_price = bid;
                pos.current_value = pos.size * bid;
                got_ws = true;
            }
        }
        if !got_ws {
            needs_clob.push(i);
        }
    }
    drop(orderbook_15m);
    drop(orderbook_5m);

    // 第二步：非当前窗口的活跃持仓，实时查 CLOB best_ask
    if !needs_clob.is_empty() {
        let clob_host = crate::arb_strategy::clob_client::configured_clob_host();
        if let Ok(clob) = polymarket_client_sdk_v2::clob::Client::new(
            &clob_host,
            polymarket_client_sdk_v2::clob::Config::default(),
        ) {
            let reqs: Vec<OrderBookSummaryRequest> = needs_clob
                .iter()
                .map(|&i| {
                    let token_u256 = all_positions[i].asset.parse::<U256>().unwrap_or_default();
                    OrderBookSummaryRequest::builder()
                        .token_id(token_u256)
                        .build()
                })
                .collect();
            if let Ok(books) = clob.order_books(&reqs).await {
                let mut bid_map: std::collections::HashMap<String, f64> =
                    std::collections::HashMap::new();
                for ob in books {
                    if let Some(top) = ob.bids.first() {
                        let bid: f64 = top.price.to_string().parse().unwrap_or(0.0);
                        if bid > 0.0 {
                            bid_map.insert(ob.asset_id.to_string(), bid);
                        }
                    }
                }
                for &i in &needs_clob {
                    if let Some(&bid) = bid_map.get(&all_positions[i].asset) {
                        all_positions[i].cur_price = bid;
                        all_positions[i].current_value = all_positions[i].size * bid;
                    }
                }
            }
        }
    }

    // 第三步：统一重算盈亏（买入价 = Data API avg_price，现价 = 上面实时查的）
    for pos in all_positions.iter_mut() {
        pos.pnl = pos.current_value - pos.initial_value;
        pos.pnl_pct = if pos.initial_value > 0.0 {
            pos.pnl / pos.initial_value * 100.0
        } else {
            0.0
        };
    }

    let total_value: f64 = all_positions.iter().map(|p| p.current_value).sum();
    let total_pnl: f64 = all_positions.iter().map(|p| p.pnl).sum();
    let redeemable_count = all_positions.iter().filter(|p| p.redeemable).count();
    let cache_ts = state
        .all_positions_cache_ts
        .load(std::sync::atomic::Ordering::Relaxed);
    let cache_age = chrono::Utc::now().timestamp() - cache_ts;

    Json(serde_json::json!({
        "positions": all_positions,
        "total_value": total_value,
        "total_pnl": total_pnl,
        "count": all_positions.len(),
        "redeemable_count": redeemable_count,
        "cache_age": cache_age
    }))
}

/// 诊断 API：对比 Data API 余额 vs 链上真实余额
///
/// 用于排查 "not enough balance / allowance" 问题
pub async fn api_diagnose_positions() -> Json<serde_json::Value> {
    use crate::arb_strategy::market::query_ctf_balance_onchain;

    let address = match clob_client::configured_trading_wallet_address().await {
        Ok(address) => address,
        Err(e) => {
            return Json(serde_json::json!({
                "error": e,
                "positions": []
            }));
        }
    };
    let wallet_address = format!("{:?}", address);
    let data_client = DataClient::default();

    // 查询 Data API 持仓
    let request = PositionsRequest::builder().user(address).build();

    let positions = match data_client.positions(&request).await {
        Ok(p) => p,
        Err(e) => {
            return Json(serde_json::json!({
                "error": format!("查询 Data API 失败: {}", e),
                "positions": []
            }));
        }
    };

    let mut results = Vec::new();

    for p in &positions {
        let api_size: f64 = p.size.to_string().parse().unwrap_or(0.0);
        let asset_str = p.asset.to_string();

        // 查询链上真实余额
        let onchain_balance = match query_ctf_balance_onchain(&wallet_address, &asset_str).await {
            Ok(bal) => Some(bal),
            Err(e) => {
                println!("⚠️ 查链上余额失败 {}: {}", p.title, e);
                None
            }
        };

        // 查询 CLOB 可用余额（sync_conditional_balance 返回的已经是正常单位）
        let clob_balance =
            match crate::arb_strategy::clob_client::sync_conditional_balance(&asset_str).await {
                Ok(bal) => Some(bal),
                Err(e) => {
                    println!("⚠️ 查 CLOB 余额失败 {}: {}", p.title, e);
                    None
                }
            };

        // 状态判断：优先用 CLOB 余额（更可靠），链上查询可能失败
        let effective_balance = clob_balance.or(onchain_balance).unwrap_or(0.0);

        let status = if p.redeemable {
            "可 Redeem（已结算赢了）"
        } else if onchain_balance == Some(0.0) && api_size > 0.0 {
            "⚠️ 链上已清空（可能已结算输了）"
        } else if clob_balance == Some(0.0) && api_size > 0.0 {
            "⚠️ CLOB 余额为 0（可能已结算或需要授权）"
        } else if effective_balance >= 1.0 {
            "✅ 可卖出"
        } else if effective_balance > 0.0 {
            "数量太少 (<1)"
        } else {
            "无余额"
        };

        results.push(serde_json::json!({
            "title": p.title,
            "outcome": p.outcome,
            "asset": asset_str,
            "api_size": api_size,
            "onchain_balance": onchain_balance,
            "clob_balance": clob_balance,
            "redeemable": p.redeemable,
            "status": status
        }));
    }

    Json(serde_json::json!({
        "wallet": wallet_address,
        "count": results.len(),
        "positions": results,
        "hint": "如果 onchain_balance=0 但 api_size>0，说明市场已结算，Data API 缓存延迟"
    }))
}

/// 一键卖出所有持仓
///
/// 卖出策略优化:
/// - 优先使用实时 WS best_bid 作为卖出价（更精准）
/// - 如果 WS 没有（例如上一窗口持仓），回退到 HTTP order_book API 获取 best_bid
/// - 如果仍然没有，回退到 Data API cur_price * 0.97
/// - 设置 5 分钟订单过期时间（避免长期挂单）
/// - 止损 buffer 50bps = 0.5%
pub async fn api_sell_all(
    State(state): State<Arc<AppState>>,
) -> Json<crate::arb_strategy::types::SellAllResponse> {
    use crate::arb_strategy::types::{SellAllResponse, SellOrderResult};
    use chrono::{TimeDelta, Utc};
    use polymarket_client_sdk_v2::clob::types::{OrderType, Side};
    use polymarket_client_sdk_v2::types::Decimal;

    // 卖出订单过期时间（分钟）
    const SELL_ORDER_EXPIRY_MINUTES: i64 = 5;

    let address = match clob_client::configured_trading_wallet_address().await {
        Ok(address) => address,
        Err(e) => {
            return Json(SellAllResponse {
                success: false,
                message: e,
                sold_count: 0,
                skipped_count: 0,
                total_value: 0.0,
                orders: vec![],
            });
        }
    };
    let data_client = DataClient::default();

    // 查询所有持仓
    let request = PositionsRequest::builder().user(address).build();
    let positions = match data_client.positions(&request).await {
        Ok(p) => p,
        Err(e) => {
            return Json(SellAllResponse {
                success: false,
                message: format!("查询持仓失败: {}", e),
                sold_count: 0,
                skipped_count: 0,
                total_value: 0.0,
                orders: vec![],
            });
        }
    };

    if positions.is_empty() {
        return Json(SellAllResponse {
            success: true,
            message: "没有持仓需要卖出".to_owned(),
            sold_count: 0,
            skipped_count: 0,
            total_value: 0.0,
            orders: vec![],
        });
    }

    // 创建/复用 v2 CLOB 客户端
    let (client, signer) = match crate::arb_strategy::clob_client::get_trading_client().await {
        Ok(pair) => pair,
        Err(e) => {
            return Json(SellAllResponse {
                success: false,
                message: format!("CLOB v2 客户端初始化失败: {}", e),
                sold_count: 0,
                skipped_count: 0,
                total_value: 0.0,
                orders: vec![],
            });
        }
    };

    let mut orders = Vec::new();
    let mut sold_count = 0;
    let mut skipped_count = 0;
    let mut total_value = 0.0;

    // 获取最新订单簿数据和市场映射
    let orderbook = state.latest_orderbook.read().await.clone();
    let markets = state.markets.read().await;

    // 建立 token_id -> (token_name, side) 的反查表
    let mut token_id_map: std::collections::HashMap<String, (String, String)> =
        std::collections::HashMap::new();
    for (token_name, market) in markets.iter() {
        token_id_map.insert(
            market.up_token_id.clone(),
            (token_name.clone(), "UP".to_string()),
        );
        token_id_map.insert(
            market.down_token_id.clone(),
            (token_name.clone(), "DOWN".to_string()),
        );
    }
    drop(markets);

    // 🔧 收集 WS orderbook 中找不到 best_bid 的 token_ids（上一窗口持仓）
    let mut missing_assets: Vec<String> = Vec::new();
    for p in &positions {
        let asset_str = p.asset.to_string();
        let has_ws_bid = token_id_map
            .get(&asset_str)
            .and_then(|(token_name, side)| {
                orderbook
                    .get(token_name)
                    .and_then(|books| books.get(side))
                    .and_then(|b| b.best_bid)
            })
            .is_some();
        if !has_ws_bid {
            missing_assets.push(asset_str);
        }
    }

    // 🔧 批量请求 HTTP order_books 获取 fallback best_bid
    use polymarket_client_sdk_v2::clob::types::request::OrderBookSummaryRequest;
    let mut fallback_best_bid: std::collections::HashMap<String, f64> =
        std::collections::HashMap::new();
    if !missing_assets.is_empty() {
        let reqs: Vec<_> = missing_assets
            .iter()
            .map(|id| {
                let token_u256 = id.parse::<U256>().unwrap_or_default();
                OrderBookSummaryRequest::builder()
                    .token_id(token_u256)
                    .build()
            })
            .collect();
        if let Ok(resp) = client.order_books(&reqs).await {
            for ob in resp {
                if let Some(top) = ob.bids.first() {
                    let bid: f64 = top.price.to_string().parse().unwrap_or(0.0);
                    if bid > 0.0 {
                        fallback_best_bid.insert(ob.asset_id.to_string(), bid);
                    }
                }
            }
        }
    }

    for p in &positions {
        let asset_str = p.asset.to_string();
        let api_size: f64 = p.size.to_string().parse().unwrap_or(0.0);
        let cur_price: f64 = p.cur_price.to_string().parse().unwrap_or(0.0);

        // 通过 token_id (asset) 反查 token 名称和 side，获取实时 best_bid
        // 优先 WS -> HTTP fallback
        let best_bid = token_id_map
            .get(&asset_str)
            .and_then(|(token_name, side)| {
                orderbook
                    .get(token_name)
                    .and_then(|books| books.get(side))
                    .and_then(|b| b.best_bid)
            })
            .or_else(|| fallback_best_bid.get(&asset_str).copied());

        // 🔧 先检查链上实际余额（Data API 可能是缓存数据）
        let (chain_balance, is_redeemable) =
            match crate::arb_strategy::trade::query_token_balance(&asset_str).await {
                Ok((bal, redeem)) => (bal, redeem),
                Err(e) => {
                    skipped_count += 1;
                    orders.push(SellOrderResult {
                        title: p.title.clone(),
                        outcome: p.outcome.clone(),
                        size: api_size,
                        price: cur_price,
                        order_id: None,
                        success: false,
                        error: Some(format!("查询链上余额失败: {}", e)),
                        chain_balance: None,
                        clob_allowance: None,
                    });
                    continue;
                }
            };

        // CLOB allowance（Conditional）— 优先用 CLOB 允许额与链上余额的较小值
        use polymarket_client_sdk_v2::clob::types::{AssetType, request::BalanceAllowanceRequest};
        let clob_allowance_balance: Option<f64>;

        // 🔧 先同步 CLOB 系统中的余额（重要！带重试）
        let sync_request = BalanceAllowanceRequest::builder()
            .asset_type(AssetType::Conditional)
            .token_id(p.asset)
            .build();

        let mut sync_success = false;
        for retry in 0..3 {
            match client.update_balance_allowance(sync_request.clone()).await {
                Ok(_) => {
                    sync_success = true;
                    break;
                }
                Err(_) => {
                    if retry < 2 {
                        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                    }
                    // 静默重试，无需输出日志
                }
            }
        }

        // 🔧 再查询 CLOB 侧的可用余额
        let allowance_req = BalanceAllowanceRequest::builder()
            .asset_type(AssetType::Conditional)
            .token_id(p.asset)
            .build();

        match client.balance_allowance(allowance_req).await {
            Ok(allowance) => {
                let clob_balance: f64 = allowance.balance.to_string().parse().unwrap_or(0.0);
                clob_allowance_balance = Some(clob_balance);

                if clob_balance < 1e-6 {
                    skipped_count += 1;
                    // 提供更详细的错误信息
                    let error_msg = if !sync_success {
                        format!(
                            "CLOB 同步失败，链上余额 {:.2} 无法卖出。请检查是否已完成 CTF Approve",
                            chain_balance
                        )
                    } else if chain_balance > 1.0 {
                        format!(
                            "链上有余额 ({:.2}) 但 CLOB 显示 0，可能需要先执行 CTF Approve 授权",
                            chain_balance
                        )
                    } else {
                        "CLOB 可用余额为 0（可能已结算或 Redeem）".to_owned()
                    };
                    orders.push(SellOrderResult {
                        title: p.title.clone(),
                        outcome: p.outcome.clone(),
                        size: 0.0,
                        price: cur_price,
                        order_id: None,
                        success: false,
                        error: Some(error_msg),
                        chain_balance: Some(chain_balance),
                        clob_allowance: Some(clob_balance),
                    });
                    continue;
                }
            }
            Err(e) => {
                skipped_count += 1;
                orders.push(SellOrderResult {
                    title: p.title.clone(),
                    outcome: p.outcome.clone(),
                    size: 0.0,
                    price: cur_price,
                    order_id: None,
                    success: false,
                    error: Some(format!("查询 CLOB 余额失败: {}。请检查网络连接", e)),
                    chain_balance: Some(chain_balance),
                    clob_allowance: None,
                });
                continue;
            }
        }

        // 使用链上余额与 CLOB allowance 的最小值
        let size = clob_allowance_balance
            .map(|a| chain_balance.min(a))
            .unwrap_or(chain_balance);

        // 跳过数量太少的
        if size < 1.0 {
            skipped_count += 1;
            let reason = if api_size >= 1.0 && size < 1.0 {
                format!(
                    "链上余额不足 ({:.2})，API显示 {:.2}（可能已结算）",
                    size, api_size
                )
            } else {
                "数量太少 (<1)".to_owned()
            };
            orders.push(SellOrderResult {
                title: p.title.clone(),
                outcome: p.outcome.clone(),
                size: api_size,
                price: cur_price,
                order_id: None,
                success: false,
                error: Some(reason),
                chain_balance: Some(chain_balance),
                clob_allowance: clob_allowance_balance,
            });
            continue;
        }

        // 跳过可 redeem 的（应该去 redeem 而不是卖）
        if p.redeemable || is_redeemable {
            skipped_count += 1;
            orders.push(SellOrderResult {
                title: p.title.clone(),
                outcome: p.outcome.clone(),
                size,
                price: cur_price,
                order_id: None,
                success: false,
                error: Some("可 redeem，请使用 Redeem 功能".to_owned()),
                chain_balance: Some(chain_balance),
                clob_allowance: clob_allowance_balance,
            });
            continue;
        }

        // CLOB 要求 size 最多 2 位小数，必须向下截断（不能四舍五入）
        let truncated_size = (size * 100.0).floor() / 100.0;

        // 🔧 修复12: 卖价计算：WS best_bid -> HTTP fallback -> 市价卖出 FAK
        let (sell_price, use_market_order) = if let Some(bid) = best_bid {
            (((bid * 1000.0).floor() / 1000.0).max(0.001), false)
        } else {
            // 无 best_bid，改用市价卖出 FAK（最快速度卖出）
            println!(
                "⚠️ {} {} 未取到 best_bid，使用市价卖出 FAK",
                p.title.chars().take(30).collect::<String>(),
                p.outcome
            );
            (cur_price, true) // 价格仅用于记录
        };

        if use_market_order {
            // 🔧 市价卖出 FAK 模式
            println!(
                "📤 {} {} 市价卖出 {:.2} 股 (FAK)",
                p.title.chars().take(30).collect::<String>(),
                p.outcome,
                truncated_size
            );

            let shares_decimal =
                Decimal::from_str(&format!("{:.2}", truncated_size)).unwrap_or_default();
            match crate::arb_strategy::clob_client::submit_market_sell(&asset_str, shares_decimal)
                .await
            {
                Ok(result) => {
                    let filled_shares: f64 =
                        result.making_amount.to_string().parse().unwrap_or(0.0);
                    let filled_amount: f64 =
                        result.taking_amount.to_string().parse().unwrap_or(0.0);
                    let actual_price = if filled_shares > 0.0 {
                        filled_amount / filled_shares
                    } else {
                        cur_price
                    };

                    sold_count += 1;
                    total_value += filled_amount;
                    orders.push(SellOrderResult {
                        title: p.title.clone(),
                        outcome: p.outcome.clone(),
                        size: filled_shares,
                        price: actual_price,
                        order_id: Some(result.order_id),
                        success: true,
                        error: None,
                        chain_balance: Some(chain_balance),
                        clob_allowance: clob_allowance_balance,
                    });
                    println!(
                        "✅ {} {} 市价卖出成功: {:.2} 股 @ {:.1}¢",
                        p.title.chars().take(30).collect::<String>(),
                        p.outcome,
                        filled_shares,
                        actual_price * 100.0
                    );
                }
                Err(e) => {
                    orders.push(SellOrderResult {
                        title: p.title.clone(),
                        outcome: p.outcome.clone(),
                        size: truncated_size,
                        price: cur_price,
                        order_id: None,
                        success: false,
                        error: Some(format!("市价卖出失败: {}", e)),
                        chain_balance: Some(chain_balance),
                        clob_allowance: clob_allowance_balance,
                    });
                }
            }
            continue; // 市价单处理完毕，跳过下面的限价单逻辑
        }

        println!(
            "📤 {} {} 卖出价: {:.1}¢ (best_bid)",
            p.title.chars().take(30).collect::<String>(),
            p.outcome,
            sell_price * 100.0
        );

        // 设置订单过期时间（Polymarket 要求额外加 60 秒安全缓冲）
        let expiration =
            Utc::now() + TimeDelta::seconds(60) + TimeDelta::minutes(SELL_ORDER_EXPIRY_MINUTES);

        let order = match client
            .limit_order()
            .token_id(p.asset)
            .side(Side::Sell)
            .price(Decimal::from_str(&format!("{:.3}", sell_price)).unwrap_or_default())
            .size(Decimal::from_str(&format!("{:.2}", truncated_size)).unwrap_or_default())
            .order_type(OrderType::GTD) // Good Till Date
            .expiration(expiration) // 5 分钟后过期
            .build()
            .await
        {
            Ok(o) => o,
            Err(e) => {
                orders.push(SellOrderResult {
                    title: p.title.clone(),
                    outcome: p.outcome.clone(),
                    size,
                    price: sell_price,
                    order_id: None,
                    success: false,
                    error: Some(format!("创建订单失败: {}", e)),
                    chain_balance: Some(chain_balance),
                    clob_allowance: clob_allowance_balance,
                });
                continue;
            }
        };

        let signed = match client.sign(&signer, order).await {
            Ok(s) => s,
            Err(e) => {
                orders.push(SellOrderResult {
                    title: p.title.clone(),
                    outcome: p.outcome.clone(),
                    size,
                    price: sell_price,
                    order_id: None,
                    success: false,
                    error: Some(format!("签名失败: {}", e)),
                    chain_balance: Some(chain_balance),
                    clob_allowance: clob_allowance_balance,
                });
                continue;
            }
        };

        match client.post_order(signed).await {
            Ok(result) => {
                // 🔧 等待并查询订单状态
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;

                use polymarket_client_sdk_v2::clob::types::OrderStatusType;
                let (status, matched_size) =
                    match crate::arb_strategy::trade::query_order_status(&result.order_id).await {
                        Ok((s, m, _, _)) => (s, m),
                        Err(_) => (OrderStatusType::Live, 0.0),
                    };

                let (actual_success, actual_size, status_msg) = match status {
                    OrderStatusType::Matched => {
                        let actual = if matched_size > 0.0 {
                            matched_size
                        } else {
                            size
                        };
                        (true, actual, None)
                    }
                    OrderStatusType::Live => {
                        // 挂单中，部分成交
                        if matched_size > 0.01 {
                            (
                                true,
                                matched_size,
                                Some(format!("部分成交 {:.2}/{:.2}", matched_size, size)),
                            )
                        } else {
                            (true, size, Some("挂单中，等待成交".to_owned()))
                        }
                    }
                    _ => (false, 0.0, Some(format!("订单状态: {:?}", status))),
                };

                if actual_success {
                    sold_count += 1;
                    total_value += actual_size * sell_price;
                }

                orders.push(SellOrderResult {
                    title: p.title.clone(),
                    outcome: p.outcome.clone(),
                    size: actual_size,
                    price: sell_price,
                    order_id: Some(result.order_id),
                    success: actual_success,
                    error: status_msg,
                    chain_balance: Some(chain_balance),
                    clob_allowance: clob_allowance_balance,
                });
            }
            Err(e) => {
                orders.push(SellOrderResult {
                    title: p.title.clone(),
                    outcome: p.outcome.clone(),
                    size,
                    price: sell_price,
                    order_id: None,
                    success: false,
                    error: Some(format!("提交失败: {}", e)),
                    chain_balance: Some(chain_balance),
                    clob_allowance: clob_allowance_balance,
                });
            }
        }
    }

    Json(SellAllResponse {
        success: sold_count > 0 || positions.is_empty(),
        message: format!("卖出完成: {} 成功, {} 跳过", sold_count, skipped_count),
        sold_count,
        skipped_count,
        total_value,
        orders,
    })
}

/// 修复历史交易数据
/// 1. 从链上获取真实活动记录填充 events
/// 2. 重新计算 cost = shares × buy_price
/// 3. 重新验证官方结果，修复被错误标记的 status
pub async fn api_fix_trades(State(state): State<Arc<AppState>>) -> Json<serde_json::Value> {
    use crate::arb_strategy::config::save_trades;
    use crate::arb_strategy::strategy::fetch_official_outcome;
    use crate::arb_strategy::trade::query_order_status;
    use crate::arb_strategy::types::{TradeEvent, TrendTradeStatus};
    use polymarket_client_sdk_v2::clob::types::OrderStatusType;
    use polymarket_client_sdk_v2::data::Client as DataClient;
    use polymarket_client_sdk_v2::data::types::ActivityType;
    use polymarket_client_sdk_v2::data::types::request::ActivityRequest;

    let mut trades = state.trend_trades.write().await;
    let mut fixed_count = 0;
    let mut status_fixed_count = 0;
    let mut stop_loss_fixed_count = 0;
    let mut total_diff = 0.0;
    let mut events_synced_count = 0usize;

    // ========== 0. 从链上获取活动数据并填充 events ==========
    match clob_client::configured_trading_wallet_address().await {
        Ok(address) => {
            let data_client = DataClient::default();

            // 获取最早的交易时间作为查询起点
            let earliest_ts = trades
                .iter()
                .filter(|t| !t.is_paper)
                .map(|t| t.window_timestamp)
                .min()
                .unwrap_or(0);

            if earliest_ts > 0 {
                println!("📡 从链上获取活动数据 (起始时间: {})...", earliest_ts);

                // 查询 TRADE 和 REDEEM 活动
                let start_ts = (earliest_ts - 3600).max(0) as u64;
                let request = match ActivityRequest::builder()
                    .user(address)
                    .activity_types(vec![ActivityType::Trade, ActivityType::Redeem])
                    .start(start_ts) // 提前 1 小时
                    .limit(500)
                {
                    Ok(builder) => builder.build(),
                    Err(e) => {
                        println!("⚠️ 构建活动请求失败: {:?}", e);
                        return Json(serde_json::json!({
                            "success": false,
                            "message": format!("构建活动请求失败: {:?}", e)
                        }));
                    }
                };

                match data_client.activity(&request).await {
                    Ok(activities) => {
                        println!("📊 获取到 {} 条链上活动", activities.len());

                        // 获取 markets 数据用于后续匹配（预留扩展）
                        let _markets = state.markets.read().await;
                        drop(_markets);

                        // 遍历活动，匹配到对应交易并填充 events
                        for activity in activities {
                            let _condition_id = activity
                                .condition_id
                                .map(|c| format!("{:#x}", c))
                                .unwrap_or_default();
                            let activity_ts = activity.timestamp;
                            let activity_window = (activity_ts / 900) * 900; // 计算所属 15min 窗口

                            // 查找匹配的交易（同一窗口）
                            for trade in trades.iter_mut() {
                                if trade.is_paper {
                                    continue;
                                }

                                // 按窗口时间匹配
                                if trade.window_timestamp != activity_window {
                                    continue;
                                }

                                // 检查是否已存在相同的事件（避免重复）
                                let tx_hash = format!("{:#x}", activity.transaction_hash);
                                if trade
                                    .events
                                    .iter()
                                    .any(|e| e.tx_hash.as_ref() == Some(&tx_hash))
                                {
                                    continue;
                                }

                                // 根据活动类型创建事件
                                let event_type = match activity.activity_type {
                                    ActivityType::Trade => {
                                        // 判断是买入还是卖出
                                        if let Some(side) = &activity.side {
                                            match side {
                                                polymarket_client_sdk_v2::data::types::Side::Buy => "buy",
                                                polymarket_client_sdk_v2::data::types::Side::Sell => "stop_loss", // 链上卖出可能是止损
                                                _ => "trade", // 其他未知类型
                                            }
                                        } else {
                                            "trade"
                                        }
                                    }
                                    ActivityType::Redeem => "settle_win",
                                    _ => continue, // 其他类型暂不处理
                                };

                                let size: f64 = activity.size.to_string().parse().unwrap_or(0.0);
                                let usdc_size: f64 =
                                    activity.usdc_size.to_string().parse().unwrap_or(0.0);
                                let price: f64 = activity
                                    .price
                                    .map(|p| p.to_string().parse().unwrap_or(0.0))
                                    .unwrap_or(if size > 0.0 { usdc_size / size } else { 0.0 });

                                // 计算盈亏
                                let pnl = if event_type == "settle_win" {
                                    // Redeem: 获得金额 - 成本
                                    usdc_size - (size * trade.buy_price)
                                } else if event_type == "stop_loss" {
                                    // 卖出: 获得金额 - 成本
                                    usdc_size - (size * trade.buy_price)
                                } else {
                                    0.0
                                };

                                let event = TradeEvent {
                                    event_type: event_type.to_string(),
                                    shares: size,
                                    price,
                                    pnl,
                                    timestamp: activity_ts,
                                    order_id: None,
                                    tx_hash: Some(tx_hash.clone()),
                                };

                                trade.events.push(event);

                                // 如果是卖出事件，累计 realized_pnl
                                if event_type == "stop_loss" {
                                    trade.realized_pnl += pnl;
                                }

                                // 添加 tx_hash 到交易记录
                                if !trade.tx_hashes.contains(&tx_hash) {
                                    trade.tx_hashes.push(tx_hash);
                                }

                                events_synced_count += 1;
                                println!(
                                    "   📝 添加事件: {} {} {} - {} {:.2}股 @ {:.1}¢",
                                    trade.token,
                                    trade.side,
                                    event_type,
                                    if pnl >= 0.0 { "+" } else { "" },
                                    size,
                                    price * 100.0
                                );
                            }
                        }
                    }
                    Err(e) => {
                        println!("⚠️ 获取链上活动失败: {}", e);
                    }
                }
            }
        }
        Err(e) => {
            println!("⚠️ 无法解析 trading wallet，跳过链上活动同步: {}", e);
        }
    }

    // ========== 1. 验证止损订单和 SoldAt99 是否真的成交 ==========
    // 找出所有 StopLoss 或 SoldAt99 状态的真实交易，验证订单是否真的成交
    let sell_trades: Vec<(usize, String, TrendTradeStatus)> = trades
        .iter()
        .enumerate()
        .filter(|(_, t)| {
            (t.status == TrendTradeStatus::StopLoss || t.status == TrendTradeStatus::SoldAt99)
            && !t.is_paper  // 只验证真实交易
            && !t.id.is_empty() // 有订单 ID
        })
        .map(|(i, t)| (i, t.id.clone(), t.status.clone()))
        .collect();

    let mut sold_at_99_fixed = 0usize;
    println!("📊 找到 {} 笔卖出交易需要验证成交状态", sell_trades.len());

    for (idx, order_id, original_status) in sell_trades {
        let trade = &trades[idx];
        let status_name = match original_status {
            TrendTradeStatus::StopLoss => "止损",
            TrendTradeStatus::SoldAt99 => "99¢卖出",
            _ => "未知",
        };
        println!(
            "🔍 验证{}订单: {} {} - {}",
            status_name, trade.token, trade.side, order_id
        );

        match query_order_status(&order_id).await {
            Ok((status, matched_size, original_size, _)) => {
                match status {
                    OrderStatusType::Matched => {
                        println!(
                            "   ✅ {}订单已成交 (matched={:.2})",
                            status_name, matched_size
                        );
                        // 已成交，不需要修改
                    }
                    OrderStatusType::Live => {
                        // 订单还在挂单中，说明没完全成交
                        println!(
                            "   ⚠️ {}订单仍在挂单中！matched={:.2}/{:.2}",
                            status_name, matched_size, original_size
                        );
                        if matched_size < 0.01 {
                            // 几乎没成交，改回 Holding
                            let trade = &mut trades[idx];
                            trade.status = TrendTradeStatus::Holding;
                            trade.sell_price = None;
                            trade.profit = None;
                            trade.profit_pct = None;
                            trade.settled_at = None;
                            if original_status == TrendTradeStatus::StopLoss {
                                stop_loss_fixed_count += 1;
                            } else {
                                sold_at_99_fixed += 1;
                            }
                            println!("   🔧 修复: {:?} → Holding (订单未成交)", original_status);
                        }
                    }
                    OrderStatusType::Canceled | OrderStatusType::Unmatched => {
                        // 订单已取消或未匹配，改回 Holding
                        println!(
                            "   ❌ {}订单已取消/未匹配 (status={:?})",
                            status_name, status
                        );
                        let trade = &mut trades[idx];
                        trade.status = TrendTradeStatus::Holding;
                        trade.sell_price = None;
                        trade.profit = None;
                        trade.profit_pct = None;
                        trade.settled_at = None;
                        if original_status == TrendTradeStatus::StopLoss {
                            stop_loss_fixed_count += 1;
                        } else {
                            sold_at_99_fixed += 1;
                        }
                        println!(
                            "   🔧 修复: {:?} → Holding (订单取消/未匹配)",
                            original_status
                        );
                    }
                    _ => {
                        println!("   ℹ️ 订单状态: {:?}", status);
                    }
                }
            }
            Err(e) => {
                println!("   ⚠️ 查询订单失败: {}", e);
            }
        }
    }

    // ========== 2. 验证 Lost 状态的官方结果 ==========
    // 收集需要验证官方结果的交易
    let trades_to_verify: Vec<(usize, String, String, i64)> = trades
        .iter()
        .enumerate()
        .filter(|(_, t)| {
            // 修复被标记为 lost 且 sell_price=0 的交易
            // 这些可能是之前 bug 导致的错误标记（链上余额为0时直接标记失败）
            // 不管 profit 是多少，只要状态是 lost 且卖出价为0，都需要重新验证
            t.status == TrendTradeStatus::Lost && t.sell_price == Some(0.0) && !t.is_paper // 只修复真实交易
        })
        .map(|(i, t)| (i, t.token.clone(), t.side.clone(), t.window_timestamp))
        .collect();

    println!("📊 找到 {} 笔需要验证的交易", trades_to_verify.len());

    // 验证官方结果并修复状态
    for (idx, token, side, window_ts) in trades_to_verify {
        println!("🔍 验证: {} {} 窗口 {} ...", token, side, window_ts);

        if let Some(official_winner) = fetch_official_outcome(&token, window_ts).await {
            let trade = &mut trades[idx];
            let won = official_winner == trade.side;

            println!(
                "   官方结果: {} 赢, 我们押注: {} → {}",
                official_winner,
                trade.side,
                if won { "✅ 赢" } else { "❌ 输" }
            );

            if won {
                // 官方结果显示赢了，但被错误标记为 lost
                let sell_value = trade.shares * 1.0;
                let profit = sell_value - trade.cost;
                let profit_pct = profit / trade.cost * 100.0;

                println!(
                    "🔧 修复状态: {} {} {} 窗口 {} | lost → won (利润: +${:.2})",
                    trade.id, trade.token, trade.side, window_ts, profit
                );

                trade.status = TrendTradeStatus::Won;
                trade.sell_price = Some(1.0);
                trade.profit = Some(profit);
                trade.profit_pct = Some(profit_pct);
                status_fixed_count += 1;
            } else {
                println!(
                    "✅ 确认失败: {} {} 窗口 {} | 官方: {} 赢",
                    trade.token, trade.side, window_ts, official_winner
                );
            }
        } else {
            println!("⚠️ 无法获取官方结果: {} 窗口 {}", token, window_ts);
        }
    }

    // 修复 cost 计算
    for trade in trades.iter_mut() {
        // 计算正确的 cost = shares × buy_price
        let correct_cost = trade.shares * trade.buy_price;
        let old_cost = trade.cost;

        // 如果差异超过 0.01，说明需要修复
        if (old_cost - correct_cost).abs() > 0.01 {
            let diff = old_cost - correct_cost;
            total_diff += diff;

            // 修复 cost
            trade.cost = correct_cost;

            // 重新计算 profit（如果已结算且有卖出价格）
            if let Some(sell_price) = trade.sell_price {
                if sell_price > 0.0 {
                    let sell_value = trade.shares * sell_price;
                    let new_profit = sell_value - correct_cost;
                    let new_profit_pct = new_profit / correct_cost * 100.0;

                    trade.profit = Some(new_profit);
                    trade.profit_pct = Some(new_profit_pct);
                }
            }

            fixed_count += 1;
            println!(
                "🔧 修复 cost: {} {} {} | ${:.2} → ${:.2}",
                trade.id, trade.token, trade.side, old_cost, correct_cost
            );
        }
    }

    // 保存修复后的数据
    if fixed_count > 0
        || status_fixed_count > 0
        || stop_loss_fixed_count > 0
        || sold_at_99_fixed > 0
        || events_synced_count > 0
    {
        if let Err(e) = save_trades(&trades) {
            return Json(serde_json::json!({
                "success": false,
                "message": format!("保存失败: {}", e),
                "fixed_count": fixed_count,
                "status_fixed_count": status_fixed_count,
                "stop_loss_fixed_count": stop_loss_fixed_count,
                "sold_at_99_fixed": sold_at_99_fixed
            }));
        }
    }

    // 重新计算统计数据
    let mut stats = state.strategy_stats.write().await;
    let mut total_profit = 0.0;
    let mut total_invested = 0.0;
    let mut winning = 0;
    let mut losing = 0;
    let mut settled = 0;

    for trade in trades.iter() {
        if trade.profit.is_some() {
            settled += 1;
            total_invested += trade.cost;
            let profit = trade.profit.unwrap_or(0.0);
            total_profit += profit;
            if profit > 0.0 {
                winning += 1;
            } else {
                losing += 1;
            }
        }
    }

    stats.total_trades = settled as u32;
    stats.winning_trades = winning;
    stats.losing_trades = losing;
    stats.total_invested = total_invested;
    stats.total_profit = total_profit;
    stats.win_rate = if settled > 0 {
        winning as f64 / settled as f64 * 100.0
    } else {
        0.0
    };
    stats.avg_profit_per_trade = if settled > 0 {
        total_profit / settled as f64
    } else {
        0.0
    };

    // 保存统计数据
    use crate::arb_strategy::config::save_stats;
    let _ = save_stats(&stats);

    let mut messages = Vec::new();
    if events_synced_count > 0 {
        messages.push(format!("{} 条链上事件同步", events_synced_count));
    }
    if stop_loss_fixed_count > 0 {
        messages.push(format!(
            "{} 条止损订单修复 (未成交→Holding)",
            stop_loss_fixed_count
        ));
    }
    if sold_at_99_fixed > 0 {
        messages.push(format!(
            "{} 条99¢卖出修复 (未成交→Holding)",
            sold_at_99_fixed
        ));
    }
    if status_fixed_count > 0 {
        messages.push(format!("{} 条状态修复 (lost→won)", status_fixed_count));
    }
    if fixed_count > 0 {
        messages.push(format!("{} 条 cost 修复", fixed_count));
    }

    let message = if messages.is_empty() {
        "检查完成，无需修复".to_string()
    } else {
        format!("修复完成: {}", messages.join(", "))
    };

    Json(serde_json::json!({
        "success": true,
        "message": message,
        "fixed_count": fixed_count,
        "status_fixed_count": status_fixed_count,
        "stop_loss_fixed_count": stop_loss_fixed_count,
        "sold_at_99_fixed": sold_at_99_fixed,
        "events_synced_count": events_synced_count,
        "total_diff": total_diff,
        "new_stats": {
            "total_trades": stats.total_trades,
            "total_profit": stats.total_profit,
            "win_rate": stats.win_rate
        }
    }))
}

/// 获取 WebSocket 状态
pub async fn api_get_ws_status(State(state): State<Arc<AppState>>) -> Json<serde_json::Value> {
    use std::sync::atomic::Ordering;

    let last_update = state.ws_last_update.load(Ordering::Relaxed);
    let now = chrono::Utc::now().timestamp_millis();
    let since_last_update = if last_update > 0 {
        now - last_update
    } else {
        -1
    };

    // 如果超过 30 秒没有更新，认为连接可能有问题
    let status = if last_update == 0 {
        "connecting"
    } else if since_last_update > 30000 {
        "stale"
    } else if since_last_update > 15000 {
        "slow"
    } else {
        "healthy"
    };

    Json(serde_json::json!({
        "status": status,
        "last_update": last_update,
        "since_last_update_ms": since_last_update,
        "since_last_update_sec": if since_last_update > 0 { since_last_update / 1000 } else { -1 }
    }))
}

/// 触发 WebSocket 重连
pub async fn api_reconnect_ws(State(state): State<Arc<AppState>>) -> Json<serde_json::Value> {
    use std::sync::atomic::Ordering;

    // 设置重连请求标志
    state.ws_reconnect_requested.store(true, Ordering::Relaxed);

    println!("🔄 WebSocket 重连请求已触发");

    Json(serde_json::json!({
        "success": true,
        "message": "WebSocket 重连请求已发送，将在下次循环时重连"
    }))
}

/// 从链上导入历史交易记录（重构版）
///
/// 核心改进：
/// 1. 用 token_id (asset) 作为主键定位 market/outcome，不靠字符串猜
/// 2. 同一 token_id 的所有 BUY 合并计算加权成本
/// 3. SELL/REDEEM 逐笔扣减计算 realized PnL
/// 4. 匹配已有交易用 asset 而非字符串
/// 5. 放宽分页上限到 20 页 (10000 条)
/// 链上历史数据同步结果
pub struct ChainSyncResult {
    pub success: bool,
    pub message: String,
    pub imported_count: usize,
    pub updated_count: usize,
    pub skipped_unknown_token: usize,
    pub total_activities: usize,
}

/// 内部链上历史同步逻辑（供 API 和自动同步共用）
pub async fn sync_chain_history_internal(state: &Arc<AppState>) -> ChainSyncResult {
    use crate::arb_strategy::config::{load_5m_trades, load_trades, save_5m_trades, save_trades};
    use crate::arb_strategy::types::{TradeEvent, TrendTradeRecord, TrendTradeStatus};
    use polymarket_client_sdk_v2::data::Client as DataClient;
    use polymarket_client_sdk_v2::data::types::ActivityType;
    use polymarket_client_sdk_v2::data::types::request::ActivityRequest;

    let address = match clob_client::configured_trading_wallet_address().await {
        Ok(address) => address,
        Err(e) => {
            return ChainSyncResult {
                success: false,
                message: e,
                imported_count: 0,
                updated_count: 0,
                skipped_unknown_token: 0,
                total_activities: 0,
            };
        }
    };
    let data_client = DataClient::default();

    // ========== 1. 建立 token_id -> (token_name, side, interval) 反查表 ==========
    // interval: "15m" 或 "5m"，用于将链上交易路由到正确的本地文件
    let markets = state.markets.read().await;
    let mut token_id_map: std::collections::HashMap<String, (String, String, String)> =
        std::collections::HashMap::new();
    for (token_name, market) in markets.iter() {
        token_id_map.insert(
            market.up_token_id.clone(),
            (token_name.clone(), "UP".to_string(), "15m".to_string()),
        );
        token_id_map.insert(
            market.down_token_id.clone(),
            (token_name.clone(), "DOWN".to_string(), "15m".to_string()),
        );
    }
    drop(markets);

    let markets_5m = state.markets_5m.read().await;
    for (token_name, market) in markets_5m.iter() {
        token_id_map.insert(
            market.up_token_id.clone(),
            (token_name.clone(), "UP".to_string(), "5m".to_string()),
        );
        token_id_map.insert(
            market.down_token_id.clone(),
            (token_name.clone(), "DOWN".to_string(), "5m".to_string()),
        );
    }
    drop(markets_5m);

    // ========== 2. 加载现有交易，收集已有的 tx_hash 用于增量导入 ==========
    let mut trades = load_trades();
    let mut trades_5m = load_5m_trades();
    let mut existing_tx_hashes: std::collections::HashSet<String> =
        std::collections::HashSet::new();
    for trade in trades.iter().chain(trades_5m.iter()) {
        for tx in &trade.tx_hashes {
            existing_tx_hashes.insert(tx.clone());
        }
    }

    // ========== 3. 分段获取所有活动（用 end 时间戳突破 offset 10000 限制）==========
    let mut all_activities = Vec::new();
    let limit = 500;
    let max_offset = 2000; // Polymarket API offset 上限是 3000，留足余量避免边界错误
    let mut end_timestamp: Option<u64> = None; // 用于分段获取

    'outer: loop {
        let mut offset = 0i32;
        let mut batch_activities = Vec::new();

        // 每批最多获取 10000 条（offset 0 到 9500）
        loop {
            // 根据是否有 end_timestamp 构建不同的请求
            let request = if let Some(end_ts) = end_timestamp {
                // 有 end_timestamp，获取更早的数据
                let builder = ActivityRequest::builder()
                    .user(address)
                    .activity_types(vec![ActivityType::Trade, ActivityType::Redeem])
                    .end(end_ts);
                let builder = match builder.limit(limit) {
                    Ok(b) => b,
                    Err(e) => {
                        return ChainSyncResult {
                            success: false,
                            message: format!("设置 limit 失败: {:?}", e),
                            imported_count: 0,
                            updated_count: 0,
                            skipped_unknown_token: 0,
                            total_activities: 0,
                        };
                    }
                };
                match builder.offset(offset) {
                    Ok(b) => b.build(),
                    Err(e) => {
                        return ChainSyncResult {
                            success: false,
                            message: format!("设置 offset 失败: {:?}", e),
                            imported_count: 0,
                            updated_count: 0,
                            skipped_unknown_token: 0,
                            total_activities: 0,
                        };
                    }
                }
            } else {
                // 没有 end_timestamp，获取最新数据
                let builder = ActivityRequest::builder()
                    .user(address)
                    .activity_types(vec![ActivityType::Trade, ActivityType::Redeem]);
                let builder = match builder.limit(limit) {
                    Ok(b) => b,
                    Err(e) => {
                        return ChainSyncResult {
                            success: false,
                            message: format!("设置 limit 失败: {:?}", e),
                            imported_count: 0,
                            updated_count: 0,
                            skipped_unknown_token: 0,
                            total_activities: 0,
                        };
                    }
                };
                match builder.offset(offset) {
                    Ok(b) => b.build(),
                    Err(e) => {
                        return ChainSyncResult {
                            success: false,
                            message: format!("设置 offset 失败: {:?}", e),
                            imported_count: 0,
                            updated_count: 0,
                            skipped_unknown_token: 0,
                            total_activities: 0,
                        };
                    }
                }
            };

            let activities = match data_client.activity(&request).await {
                Ok(acts) => acts,
                Err(e) => {
                    let err_msg = format!("{:?}", e);
                    if err_msg.contains("offset") || err_msg.contains("3000") {
                        // offset 超限时停止分页，使用已获取的数据继续
                        all_activities.extend(batch_activities);
                        break 'outer;
                    }
                    return ChainSyncResult {
                        success: false,
                        message: format!("获取链上活动失败: {}", err_msg),
                        imported_count: 0,
                        updated_count: 0,
                        skipped_unknown_token: 0,
                        total_activities: 0,
                    };
                }
            };

            let count = activities.len();

            // 记录这批最后一条的时间戳，用于下一批
            let last_timestamp = activities.last().map(|a| a.timestamp as u64);

            // 过滤掉已经存在的 tx_hash（增量导入）
            let new_activities: Vec<_> = activities
                .into_iter()
                .filter(|a| !existing_tx_hashes.contains(&format!("{:#x}", a.transaction_hash)))
                .collect();
            batch_activities.extend(new_activities);

            // 如果返回数量少于 limit，说明已到达数据末尾
            if count < limit as usize {
                all_activities.extend(batch_activities);
                break 'outer;
            }

            // 如果达到 offset 上限，需要切换到下一个时间段
            if offset >= max_offset {
                // 用最后一条的时间戳作为下一批的 end
                if let Some(ts) = last_timestamp {
                    end_timestamp = Some(ts);
                    all_activities.extend(batch_activities);
                    break; // 跳出内层循环，继续外层循环
                } else {
                    // 没有时间戳，无法继续
                    all_activities.extend(batch_activities);
                    break 'outer;
                }
            }

            offset += limit;
        }
    }

    let activities = all_activities;

    // 如果没有新数据，直接返回
    if activities.is_empty() {
        return ChainSyncResult {
            success: true,
            message: "没有新的链上活动需要导入".to_string(),
            imported_count: 0,
            updated_count: 0,
            skipped_unknown_token: 0,
            total_activities: trades.len(),
        };
    }

    let mut imported_count = 0;
    let mut updated_count = 0;
    let mut skipped_unknown_token = 0;

    // ========== 4. 按 token_id (asset) 分组活动 ==========
    // 用 token_id 作为主键，这样同一个 outcome token 的所有买卖都聚合在一起
    let mut activity_groups: std::collections::HashMap<String, Vec<_>> =
        std::collections::HashMap::new();

    for activity in activities.iter() {
        // 使用 asset (token_id) 作为分组键
        let asset = match activity.asset {
            Some(a) if !a.is_zero() => a.to_string(),
            _ => continue,
        };
        activity_groups.entry(asset).or_default().push(activity);
    }

    // ========== 5. 处理每个 token_id 的活动 ==========
    for (asset, acts) in activity_groups {
        // ★ 按 tx_hash 去重，避免 API 返回重复数据导致累加错误
        let mut seen_tx: std::collections::HashSet<String> = std::collections::HashSet::new();
        let acts: Vec<_> = acts
            .into_iter()
            .filter(|a| seen_tx.insert(format!("{:#x}", a.transaction_hash)))
            .collect();

        // 用 token_id 反查 token、side 和 interval
        let (token, side, interval) = match token_id_map.get(&asset) {
            Some((t, s, i)) => (t.clone(), s.clone(), i.clone()),
            None => {
                // 未知 token_id，尝试从活动数据解析（回退方案）
                let first_act = match acts.first() {
                    Some(a) => a,
                    None => continue,
                };

                let title = first_act.title.clone().unwrap_or_default();
                let slug = first_act.slug.clone().unwrap_or_default();
                let outcome_str = first_act.outcome.clone().unwrap_or_default().to_uppercase();

                let parsed_token = if title.contains("BTC") || slug.contains("btc") {
                    "BTC"
                } else if title.contains("ETH") || slug.contains("eth") {
                    "ETH"
                } else if title.contains("SOL") || slug.contains("sol") {
                    "SOL"
                } else if title.contains("XRP") || slug.contains("xrp") {
                    "XRP"
                } else {
                    skipped_unknown_token += 1;
                    continue;
                };

                let parsed_side = if outcome_str.contains("UP") || outcome_str == "YES" {
                    "UP"
                } else if outcome_str.contains("DOWN") || outcome_str == "NO" {
                    "DOWN"
                } else if title.to_uppercase().contains(" UP") || slug.contains("-up") {
                    "UP"
                } else if title.to_uppercase().contains(" DOWN") || slug.contains("-down") {
                    "DOWN"
                } else {
                    println!(
                        "⚠️ 无法解析 token_id {} 的方向: outcome={}",
                        &asset[..8.min(asset.len())],
                        outcome_str
                    );
                    skipped_unknown_token += 1;
                    continue;
                };

                // 从 slug 推断 interval
                let parsed_interval = if slug.contains("-5m-") { "5m" } else { "15m" };

                println!(
                    "⚠️ token_id {} 不在当前市场映射中，通过文本解析: {} {} ({})",
                    &asset[..8.min(asset.len())],
                    parsed_token,
                    parsed_side,
                    parsed_interval
                );
                (
                    parsed_token.to_string(),
                    parsed_side.to_string(),
                    parsed_interval.to_string(),
                )
            }
        };

        // 从活动中获取 event_slug
        let event_slug = acts
            .first()
            .and_then(|a| a.event_slug.clone())
            .unwrap_or_default();

        // 根据 interval 选择操作的交易列表
        let target_trades: &mut Vec<TrendTradeRecord> = if interval == "5m" {
            &mut trades_5m
        } else {
            &mut trades
        };

        // ========== 5. 收集所有 BUY 活动，计算加权成本 ==========
        let buy_acts: Vec<_> = acts
            .iter()
            .filter(|a| {
                a.activity_type == ActivityType::Trade
                    && a.side == Some(polymarket_client_sdk_v2::data::types::Side::Buy)
            })
            .collect();

        if buy_acts.is_empty() {
            // 没有买入记录，跳过（可能是只有卖出/redeem 的孤立活动）
            continue;
        }

        // 计算所有买入的加权平均成本
        let mut total_shares = 0.0;
        let mut total_cost = 0.0;
        let mut earliest_buy_ts = i64::MAX;
        let mut buy_events = Vec::new();
        let mut tx_hashes = Vec::new();

        for buy in &buy_acts {
            let price: f64 = buy
                .price
                .as_ref()
                .map(|d| d.to_string().parse().unwrap_or(0.0))
                .unwrap_or(0.0);
            let shares: f64 = buy.size.to_string().parse().unwrap_or(0.0);
            let cost: f64 = buy.usdc_size.to_string().parse().unwrap_or(0.0);

            if shares > 0.0 && price > 0.0 {
                total_shares += shares;
                total_cost += cost;
                earliest_buy_ts = earliest_buy_ts.min(buy.timestamp);

                buy_events.push(TradeEvent {
                    event_type: "buy".to_string(),
                    shares,
                    price,
                    pnl: 0.0,
                    timestamp: buy.timestamp,
                    order_id: None,
                    tx_hash: Some(format!("{:#x}", buy.transaction_hash)),
                });
                tx_hashes.push(format!("{:#x}", buy.transaction_hash));
            }
        }

        if total_shares <= 0.0 || total_cost <= 0.0 {
            continue;
        }

        // 加权平均买入价
        let avg_buy_price = total_cost / total_shares;

        // 计算窗口时间戳（用最早买入的时间）
        let window_secs: i64 = if interval == "5m" { 300 } else { 900 };
        let window_ts = (earliest_buy_ts / window_secs) * window_secs;

        // ========== 6. 处理 SELL 和 REDEEM，逐笔扣减 ==========
        let mut remaining_shares = total_shares;
        let mut realized_pnl = 0.0;
        let mut has_sell = false;
        let mut has_redeem = false;
        let mut final_sell_price: Option<f64> = None;
        let mut latest_settle_ts: Option<i64> = None;
        let mut other_events = Vec::new();

        // 按时间排序 SELL/REDEEM 活动
        let mut settle_acts: Vec<_> = acts
            .iter()
            .filter(|a| {
                (a.activity_type == ActivityType::Trade
                    && a.side == Some(polymarket_client_sdk_v2::data::types::Side::Sell))
                    || a.activity_type == ActivityType::Redeem
            })
            .collect();
        settle_acts.sort_by_key(|a| a.timestamp);

        for act in settle_acts {
            let act_shares: f64 = act.size.to_string().parse().unwrap_or(0.0);
            let act_usdc: f64 = act.usdc_size.to_string().parse().unwrap_or(0.0);
            let act_price: f64 = act
                .price
                .as_ref()
                .map(|d| d.to_string().parse().unwrap_or(0.0))
                .unwrap_or(0.0);

            if act_shares <= 0.0 {
                continue;
            }

            // 计算这笔的盈亏（按加权成本计算）
            let cost_for_shares = avg_buy_price * act_shares;
            let pnl = act_usdc - cost_for_shares;
            realized_pnl += pnl;
            remaining_shares -= act_shares;

            let event_type = if act.activity_type == ActivityType::Redeem {
                has_redeem = true;
                final_sell_price = Some(1.0);
                "settle_win"
            } else {
                has_sell = true;
                final_sell_price = Some(act_price);
                "stop_loss"
            };

            latest_settle_ts = Some(act.timestamp);

            let act_tx_hash = format!("{:#x}", act.transaction_hash);
            other_events.push(TradeEvent {
                event_type: event_type.to_string(),
                shares: act_shares,
                price: if event_type == "settle_win" {
                    1.0
                } else {
                    act_price
                },
                pnl,
                timestamp: act.timestamp,
                order_id: None,
                tx_hash: Some(act_tx_hash.clone()),
            });

            if !tx_hashes.contains(&act_tx_hash) {
                tx_hashes.push(act_tx_hash);
            }
        }

        // 合并事件列表
        let mut all_events = buy_events;
        all_events.append(&mut other_events);
        all_events.sort_by_key(|e| e.timestamp);

        // ========== 7. 确定交易状态（需要查询官方结果）==========
        let current_ts = chrono::Utc::now().timestamp();
        let window_ended = window_ts + window_secs < current_ts; // 窗口已结束

        // 初步状态判断
        let status;
        let mut final_profit = realized_pnl;
        let mut final_profit_pct = if total_cost > 0.0 {
            realized_pnl / total_cost * 100.0
        } else {
            0.0
        };
        let mut final_sell_price_for_record = final_sell_price;

        if has_redeem && remaining_shares.abs() < 0.01 {
            // 全部 redeem → 确定是赢了
            status = TrendTradeStatus::Redeemed;
            final_sell_price_for_record = Some(1.0);
            // profit = redeem 收入 + 其他卖出收入 - 总成本（已在 realized_pnl 中）
        } else if has_redeem {
            // 部分 redeem → 押对了，还有剩余可 redeem
            status = TrendTradeStatus::Won;
            final_sell_price_for_record = Some(1.0);
            // 剩余股数也能 redeem 到 $1
            let remaining_value = remaining_shares * 1.0;
            final_profit = realized_pnl + remaining_value - (avg_buy_price * remaining_shares);
            final_profit_pct = if total_cost > 0.0 {
                final_profit / total_cost * 100.0
            } else {
                0.0
            };
        } else if window_ended {
            // 窗口已结束，需要查询官方结果来确定最终状态
            use crate::arb_strategy::strategy::fetch_official_outcome;
            use crate::arb_strategy::strategy_5m::fetch_5m_official_outcome;

            let official_winner = if interval == "5m" {
                fetch_5m_official_outcome(&token, window_ts).await
            } else {
                fetch_official_outcome(&token, window_ts).await
            };

            match official_winner {
                Some(winner) if winner == side => {
                    // 押对了！
                    if has_sell && remaining_shares.abs() < 0.01 {
                        // 全部在高位卖出（99¢），不需要 redeem
                        status = TrendTradeStatus::SoldAt99;
                    } else if has_sell {
                        // 部分止损但最终押对了
                        status = TrendTradeStatus::PartialStopLossWon;
                        final_sell_price_for_record = Some(1.0);
                        // 剩余股数可以 redeem 到 $1
                        let remaining_value = remaining_shares * 1.0;
                        final_profit =
                            realized_pnl + remaining_value - (avg_buy_price * remaining_shares);
                        final_profit_pct = if total_cost > 0.0 {
                            final_profit / total_cost * 100.0
                        } else {
                            0.0
                        };
                    } else {
                        // 没有卖出，全部可 redeem
                        status = TrendTradeStatus::Won;
                        final_sell_price_for_record = Some(1.0);
                        final_profit = total_shares * 1.0 - total_cost;
                        final_profit_pct = if total_cost > 0.0 {
                            final_profit / total_cost * 100.0
                        } else {
                            0.0
                        };
                    }
                }
                Some(_winner) => {
                    // 押错了
                    if has_sell && remaining_shares.abs() < 0.01 {
                        // 全部止损卖出，避免了更大损失
                        status = TrendTradeStatus::StopLoss;
                    } else if has_sell {
                        // 部分止损，剩余归零
                        status = TrendTradeStatus::PartialStopLossLost;
                        final_sell_price_for_record = Some(0.0);
                        // 剩余股数归零，损失 = 总成本 - 已卖出收入
                        final_profit = realized_pnl - (avg_buy_price * remaining_shares);
                        final_profit_pct = if total_cost > 0.0 {
                            final_profit / total_cost * 100.0
                        } else {
                            0.0
                        };
                    } else {
                        // 没有卖出，全部归零
                        status = TrendTradeStatus::Lost;
                        final_sell_price_for_record = Some(0.0);
                        final_profit = -total_cost;
                        final_profit_pct = -100.0;
                    }
                }
                None => {
                    // 无法获取官方结果，保持当前状态
                    if has_sell && remaining_shares.abs() < 0.01 {
                        status = TrendTradeStatus::StopLoss;
                    } else {
                        status = TrendTradeStatus::Holding;
                    }
                }
            }
        } else {
            // 窗口未结束，保持 Holding
            if has_sell && remaining_shares.abs() < 0.01 {
                status = TrendTradeStatus::StopLoss;
            } else {
                status = TrendTradeStatus::Holding;
            }
        };

        // ========== 8. 查找或创建交易记录 ==========
        // 优先用 asset (token_id) 匹配已有交易
        let existing_idx = target_trades.iter().position(|t| {
            if !t.asset.is_empty() && t.asset == asset {
                return true;
            }
            t.window_timestamp == window_ts && t.token == token && t.side == side && !t.is_paper
        });

        if let Some(idx) = existing_idx {
            // 更新已有交易
            let trade = &mut target_trades[idx];

            // 更新 asset（如果之前为空）
            if trade.asset.is_empty() {
                trade.asset = asset.clone();
            }

            // 合并 events（避免重复）
            for event in &all_events {
                if let Some(tx) = &event.tx_hash {
                    if !trade.events.iter().any(|e| e.tx_hash.as_ref() == Some(tx)) {
                        trade.events.push(event.clone());
                    }
                }
            }
            trade.events.sort_by_key(|e| e.timestamp);

            // 合并 tx_hashes
            for tx in &tx_hashes {
                if !trade.tx_hashes.contains(tx) {
                    trade.tx_hashes.push(tx.clone());
                }
            }

            // 更新汇总数据（用链上数据覆盖）
            trade.shares = total_shares;
            trade.cost = total_cost;
            trade.buy_price = avg_buy_price;
            trade.realized_pnl = realized_pnl;
            trade.status = status.clone();
            trade.sell_price = final_sell_price_for_record;
            trade.profit = Some(final_profit);
            trade.profit_pct = Some(final_profit_pct);
            trade.settled_at = latest_settle_ts;

            updated_count += 1;
            println!(
                "🔄 更新交易: {} {} | 总买入 {:.2} 股 @ ${:.4} | 已实现 PnL: ${:.2}",
                token, side, total_shares, avg_buy_price, realized_pnl
            );
        } else {
            // 创建新的交易记录
            let id = format!(
                "imported_{}_{}_{}_{}",
                token,
                side,
                window_ts,
                chrono::Utc::now().timestamp_millis()
            );

            let new_trade = TrendTradeRecord {
                id,
                token: token.clone(),
                side: side.clone(),
                strategy_mode: "trend".to_string(),
                signal_side: None,
                event_slug,
                buy_price: avg_buy_price,
                shares: total_shares,
                cost: total_cost,
                created_at: earliest_buy_ts,
                window_timestamp: window_ts,
                status: status.clone(),
                sell_price: final_sell_price_for_record,
                profit: Some(final_profit),
                profit_pct: Some(final_profit_pct),
                settled_at: if status != TrendTradeStatus::Holding {
                    latest_settle_ts.or(Some(current_ts))
                } else {
                    None
                },
                is_paper: false,
                asset: asset.clone(),
                window_end_time: {
                    let end_ts = window_ts + window_secs;
                    let dt = chrono::DateTime::from_timestamp(end_ts, 0).unwrap_or_default();
                    dt.format("%H:%M").to_string()
                },
                buy_pending: false,
                pending_sell_order_id: None,
                pending_sell_created_at: None,
                tx_hashes,
                events: all_events,
                realized_pnl,
                original_shares: total_shares,
                pending_shares: 0.0,
            };

            target_trades.push(new_trade);
            imported_count += 1;
            println!(
                "📥 导入交易 [{}]: {} {} | {} 笔买入共 {:.2} 股 @ ${:.4} | 状态: {:?}",
                interval,
                token,
                side,
                buy_acts.len(),
                total_shares,
                avg_buy_price,
                status
            );
        }
    }

    let total_activities_count = activities.len();

    // ========== 9. 保存更新后的交易记录（15min + 5min）==========
    if imported_count > 0 || updated_count > 0 {
        if let Err(e) = save_trades(&trades) {
            return ChainSyncResult {
                success: false,
                message: format!("保存 15m 交易失败: {}", e),
                imported_count,
                updated_count,
                skipped_unknown_token,
                total_activities: total_activities_count,
            };
        }
        if let Err(e) = save_5m_trades(&trades_5m) {
            return ChainSyncResult {
                success: false,
                message: format!("保存 5m 交易失败: {}", e),
                imported_count,
                updated_count,
                skipped_unknown_token,
                total_activities: total_activities_count,
            };
        }

        // 更新内存中的交易列表
        {
            let mut trend_trades = state.trend_trades.write().await;
            *trend_trades = trades;
        }
        {
            let mut trend_trades_5m = state.trend_trades_5m.write().await;
            *trend_trades_5m = trades_5m;
        }
    }

    let message = if imported_count > 0 || updated_count > 0 {
        format!(
            "✅ 导入 {} 条新交易, 更新 {} 条已有交易",
            imported_count, updated_count
        )
    } else if skipped_unknown_token > 0 {
        format!(
            "没有发现新的趋势市场交易（跳过 {} 条非趋势市场活动）",
            skipped_unknown_token
        )
    } else {
        "没有发现新的链上交易".to_string()
    };

    ChainSyncResult {
        success: true,
        message,
        imported_count,
        updated_count,
        skipped_unknown_token,
        total_activities: total_activities_count,
    }
}

/// 定期自动同步链上历史数据（每3分钟一次）
pub async fn auto_sync_chain_history(state: Arc<AppState>) {
    use crate::arb_strategy::console;

    tokio::time::sleep(std::time::Duration::from_secs(10)).await;

    // 同步间隔：3 分钟
    let sync_interval = std::time::Duration::from_secs(180);

    loop {
        let result = sync_chain_history_internal(&state).await;

        if result.success {
            // 只在有新数据时输出日志
            if result.imported_count > 0 || result.updated_count > 0 {
                console::log_info(format!(
                    "链上同步: +{} 新增, {} 更新",
                    result.imported_count, result.updated_count
                ));
            }
            // 无新数据时完全静默
        } else {
            console::log_error(format!("链上同步失败: {}", result.message));
        }

        // 等待下一次同步
        tokio::time::sleep(sync_interval).await;
    }
}

pub async fn api_import_chain_history(
    State(state): State<Arc<AppState>>,
) -> Json<serde_json::Value> {
    let result = sync_chain_history_internal(&state).await;

    Json(serde_json::json!({
        "success": result.success,
        "message": result.message,
        "imported_count": result.imported_count,
        "updated_count": result.updated_count,
        "skipped_unknown_token": result.skipped_unknown_token,
        "total_activities": result.total_activities
    }))
}
