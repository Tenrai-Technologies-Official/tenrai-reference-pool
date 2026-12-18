//! Pool client for the Tenrai wallet daemon.

use crate::{
    chain::{Hash384, Network},
    config::{format_trai, trai_atoms},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use thiserror::Error;
use url::Url;

const OUTCOME_UNKNOWN: i64 = -32002;
const FAILED: i64 = -32000;
const EXPIRED_UNUSED: i64 = -32004;
const LEGACY_COIN_INDEX_BEHIND: &str =
    "public coins are behind a certified spend; refresh from an up-to-date node before planning";
// Bound daemon replies before parsing JSON.
const MAX_WALLET_RESPONSE_BYTES: usize = 2 * 1024 * 1024;

mod budget;
mod quote;
mod work_rewards;
pub use budget::NeverSignedBudget;
pub(crate) use work_rewards::WorkReward;

#[derive(Clone)]
pub struct Wallet {
    http: reqwest::Client,
    url: Url,
    token: String,
    next_id: Arc<AtomicU64>,
}

#[derive(Debug, Error)]
pub enum WalletError {
    #[error(transparent)]
    NeverSigned(#[from] NeverSignedBudget),
    #[error("the wallet daemon deferred the payout before submission")]
    PreflightDeferred { compound_needed: bool },
    #[error("the wallet daemon is unreachable: {0}")]
    Unreachable(String),
    #[error("the wallet daemon's public coin index is behind a certified spend")]
    PublicCoinIndexBehind,
    /// The daemon proved at a finalized height past the validity that all inputs were unspent.
    #[error("the original transaction {0} expired provably unused")]
    ExpiredUnused(String),
    #[error("the wallet daemon answered {code}: {message}")]
    Rpc { code: i64, message: String },
    #[error("the wallet daemon sent an unreadable answer: {0}")]
    Answer(String),
}

#[derive(Debug, Error)]
pub enum CheckError {
    #[error(transparent)]
    Wallet(#[from] WalletError),
    #[error("the wallet daemon serves the {network} chain {chain_id}, not the node's")]
    OtherChain { network: String, chain_id: String },
    #[error(
        "the wallet daemon does not retain request IDs durably; upgrade the daemon before enabling payouts"
    )]
    DurableRequestsRequired,
}

impl WalletError {
    pub const fn outcome_unknown(&self) -> bool {
        matches!(
            self,
            Self::Rpc {
                code: OUTCOME_UNKNOWN,
                ..
            }
        )
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct Status {
    pub network: String,
    pub chain_id: String,
    pub live: bool,
    pub outputs: u64,
    pub pending_sends: u64,
    /// Absent on daemons without durable request IDs.
    #[serde(default)]
    pub durable_request_ids: bool,
    #[serde(default)]
    pub send_many_preflight_deferral: bool,
    #[serde(default)]
    pub send_many_durable_preflight_deferral: bool,
    #[serde(default)]
    pub request_archive_id: Option<String>,
    #[serde(default)]
    pub account: Option<u32>,
    /// Older daemons include compounds in the combined pending count.
    #[serde(default)]
    pub pending_compounds: Option<u64>,
    #[serde(default)]
    pub pending_executable_compounds: Option<u64>,
    #[serde(default)]
    pub compound_open_limit: bool,
    #[serde(default)]
    pub compound_for_payout: bool,
    /// The daemon can merge the smallest outputs first.
    #[serde(default)]
    pub compound_smallest_first: bool,
}

/// Daemon archive, account and chain binding from fresh status.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RequestScope {
    pub archive_id: String,
    pub account: u32,
    pub chain_id: String,
}

#[derive(Clone, Debug)]
pub struct Balance {
    pub balance: u64,
    pub available: u64,
    pub outputs: u64,
}

#[derive(Clone, Debug)]
pub struct Receipt {
    pub transaction: String,
    pub fee: u64,
    pub valid_until: u64,
    pub duplicate: bool,
}

#[derive(Deserialize)]
struct BalanceDocument {
    balance: String,
    available: String,
    outputs: u64,
}

#[derive(Deserialize)]
struct AddressDocument {
    address: String,
}

#[derive(Deserialize)]
struct ReceiptDocument {
    transaction: String,
    fee: String,
    valid_until: u64,
    #[serde(default)]
    duplicate: bool,
}

impl Wallet {
    pub fn new(base: Url, token: String) -> anyhow::Result<Self> {
        Ok(Self {
            http: crate::tls::http_client(Duration::from_secs(120))?,
            url: crate::node::endpoint(&base, "v1/rpc"),
            token,
            next_id: Arc::new(AtomicU64::new(1)),
        })
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, WalletError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let response = self
            .http
            .post(self.url.clone())
            .bearer_auth(&self.token)
            .json(&json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
            .send()
            .await
            .map_err(|error| WalletError::Unreachable(error.to_string()))?;
        let status = response.status();
        if status == reqwest::StatusCode::UNAUTHORIZED {
            return Err(WalletError::Rpc {
                code: FAILED,
                message: "the token in --wallet-token-file is not accepted".into(),
            });
        }
        let body = read_reply(response).await?;
        let mut answer: Value = serde_json::from_slice(&body)
            .map_err(|error| WalletError::Answer(error.to_string()))?;
        if answer.pointer("/result/outcome").and_then(Value::as_str) == Some("deferred")
            && !(status.is_success()
                && answer["jsonrpc"] == "2.0"
                && answer["id"] == id
                && answer.get("error").is_none())
        {
            return Err(WalletError::Answer("uncorrelated payout deferral".into()));
        }
        if let Some(error) = answer.get("error").filter(|error| !error.is_null()) {
            let code = error.get("code").and_then(Value::as_i64);
            let message = error.get("message").and_then(Value::as_str);
            if method == "balance"
                && status.is_success()
                && answer["jsonrpc"] == "2.0"
                && answer["id"] == id
                && answer.get("result").is_none()
                && (code == Some(-32001)
                    && message.is_some()
                    && error["data"]["retryable"] == true
                    && error["data"]["reason"] == "public_coin_index_behind"
                    || code == Some(FAILED)
                        && message == Some(LEGACY_COIN_INDEX_BEHIND)
                        && error["data"]["reason"].is_null())
            {
                return Err(WalletError::PublicCoinIndexBehind);
            }
            if method == "send_many"
                && status.is_success()
                && answer["jsonrpc"] == "2.0"
                && answer["id"] == id
                && answer.get("result").is_none()
                && code == Some(EXPIRED_UNUSED)
                && error["data"]["reason"] == "expired_unused"
                && error["data"]["retryable"] == false
                && let Some(transaction) = message.and_then(expired_transaction)
            {
                return Err(WalletError::ExpiredUnused(transaction));
            }
            return Err(WalletError::Rpc {
                code: code.unwrap_or(FAILED),
                message: message.unwrap_or_default().chars().take(300).collect(),
            });
        }
        Ok(answer
            .get_mut("result")
            .map(Value::take)
            .unwrap_or(Value::Null))
    }

    async fn call_as<T: serde::de::DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
    ) -> Result<T, WalletError> {
        let value = self.call(method, params).await?;
        serde_json::from_value(value).map_err(|error| WalletError::Answer(error.to_string()))
    }

    pub async fn status(&self) -> Result<Status, WalletError> {
        self.call_as("status", json!({})).await
    }

    /// Read fresh status before committing a payout attempt.
    pub async fn payment_scope(
        &self,
        network: Network,
        chain: Hash384,
    ) -> Result<(RequestScope, bool, bool), WalletError> {
        let status = self.status().await?;
        if !status.durable_request_ids
            || status.network != network.name()
            || status.chain_id != chain.to_hex()
        {
            return Err(WalletError::Answer(
                "the daemon does not provide durable requests for the payout chain".into(),
            ));
        }
        let archive_id = status.request_archive_id.ok_or_else(|| {
            WalletError::Answer(
                "the daemon does not expose its permanent request archive identity".into(),
            )
        })?;
        if archive_id.len() != 64
            || !archive_id
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(WalletError::Answer(
                "invalid request archive identity".into(),
            ));
        }
        let account = status
            .account
            .ok_or_else(|| WalletError::Answer("the daemon did not identify its account".into()))?;
        Ok((
            RequestScope {
                archive_id,
                account,
                chain_id: status.chain_id,
            },
            status.send_many_preflight_deferral,
            status.send_many_durable_preflight_deferral,
        ))
    }

    /// Verify the chain before using the daemon's receive address.
    pub async fn checked_address(
        &self,
        network: Network,
        chain_id: Hash384,
    ) -> Result<String, CheckError> {
        let status = self.status().await?;
        if status.network != network.name() || Hash384::from_hex(&status.chain_id) != Some(chain_id)
        {
            return Err(CheckError::OtherChain {
                network: status.network,
                chain_id: status.chain_id,
            });
        }
        if !status.live {
            tracing::warn!("the wallet daemon does not follow the node live yet");
        }
        if !status.durable_request_ids {
            return Err(CheckError::DurableRequestsRequired);
        }
        Ok(self.receive_address().await?)
    }

    pub async fn receive_address(&self) -> Result<String, WalletError> {
        let document: AddressDocument = self.call_as("receive", json!({})).await?;
        Ok(document.address)
    }

    pub async fn balance(&self) -> Result<Balance, WalletError> {
        let document: BalanceDocument = self.call_as("balance", json!({})).await?;
        Ok(Balance {
            balance: atoms(&document.balance)?,
            available: atoms(&document.available)?,
            outputs: document.outputs,
        })
    }

    /// Submit a payout using its durable request ID.
    pub async fn send_many(
        &self,
        recipients: &[(String, u64)],
        fee: &str,
        request_id: &str,
        subtract_fee: bool,
        dry_run: bool,
    ) -> Result<Receipt, WalletError> {
        if !dry_run && !self.status().await?.durable_request_ids {
            return Err(WalletError::Answer(
                "the wallet daemon does not retain request IDs durably".into(),
            ));
        }
        self.send_many_request(
            recipients,
            fee,
            request_id,
            subtract_fee,
            dry_run,
            None,
            false,
            None,
        )
        .await
    }

    /// Use the freshly checked scope that was committed for this attempt.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn send_many_bound(
        &self,
        recipients: &[(String, u64)],
        fee: &str,
        request_id: &str,
        subtract_fee: bool,
        scope: &RequestScope,
        recovery_only: bool,
        allow_deferral: bool,
        maximum_fee: Option<u64>,
    ) -> Result<Receipt, WalletError> {
        self.send_many_request(
            recipients,
            fee,
            request_id,
            subtract_fee,
            false,
            Some((scope, recovery_only)),
            allow_deferral,
            maximum_fee,
        )
        .await
    }

    /// Asks how the daemon closed an earlier request, without broadcasting anything.
    pub(crate) async fn closure(
        &self,
        recipients: &[(String, u64)],
        fee: &str,
        request_id: &str,
        subtract_fee: bool,
        scope: &RequestScope,
        maximum_fee: Option<u64>,
    ) -> Result<Receipt, WalletError> {
        self.send_many_request(
            recipients,
            fee,
            request_id,
            subtract_fee,
            true,
            Some((scope, true)),
            false,
            maximum_fee,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_many_request(
        &self,
        recipients: &[(String, u64)],
        fee: &str,
        request_id: &str,
        subtract_fee: bool,
        dry_run: bool,
        binding: Option<(&RequestScope, bool)>,
        allow_deferral: bool,
        maximum_fee: Option<u64>,
    ) -> Result<Receipt, WalletError> {
        let recipients: Vec<Value> = recipients
            .iter()
            .map(|(address, amount)| json!({"address": address, "amount": format_trai(*amount)}))
            .collect();
        let mut params = json!({
            "recipients": recipients,
            "fee": fee,
            "subtract_fee": subtract_fee,
            "dry_run": dry_run,
        });
        if let Some(maximum) = maximum_fee {
            params["max_fee"] = json!(format_trai(maximum));
        }
        if !dry_run || binding.is_some_and(|(_, recovery_only)| recovery_only) {
            params["request_id"] = json!(request_id);
        }
        if let Some((scope, recovery_only)) = binding {
            params["expected_request_archive_id"] = json!(scope.archive_id);
            params["expected_account"] = json!(scope.account);
            params["expected_chain_id"] = json!(scope.chain_id);
            params["recovery_only"] = json!(recovery_only);
        }
        if allow_deferral {
            params["allow_preflight_deferral"] = json!(true);
        }
        let value = self.call("send_many", params).await?;
        if let Some(outcome) = value.get("outcome") {
            match outcome.as_str() {
                Some("never_signed") => {
                    let (scope, _) = binding.ok_or_else(|| {
                        WalletError::Answer(
                            "an unbound result cannot authorize budget rejection".into(),
                        )
                    })?;
                    return Err(budget::validate(&value, request_id, scope, maximum_fee)?.into());
                }
                Some("deferred") => {
                    if allow_deferral
                        && let Some((scope, _)) = binding
                        && let Some(reason @ ("node_sync" | "compound_needed")) =
                            value.get("reason").and_then(Value::as_str)
                        && value
                            == json!({
                                "outcome": "deferred",
                                "reason": reason,
                                "request_id": request_id,
                                "request_archive_id": scope.archive_id,
                                "account": scope.account,
                                "chain_id": scope.chain_id,
                            })
                    {
                        return Err(WalletError::PreflightDeferred {
                            compound_needed: reason == "compound_needed",
                        });
                    }
                    return Err(WalletError::Answer("invalid payout deferral".into()));
                }
                Some("pending" | "finalized") => {}
                _ => {
                    return Err(WalletError::Answer(
                        "unknown payment receipt outcome".into(),
                    ));
                }
            }
        }
        let document: ReceiptDocument = serde_json::from_value(value)
            .map_err(|error| WalletError::Answer(error.to_string()))?;
        if Hash384::from_hex(&document.transaction)
            .is_none_or(|transaction| transaction.to_hex() != document.transaction)
        {
            return Err(WalletError::Answer(
                "the payout transaction ID is not canonical".into(),
            ));
        }
        let charged = atoms(&document.fee)?;
        if maximum_fee.is_some_and(|maximum| charged > maximum) {
            return Err(WalletError::Answer(
                "the acknowledged fee exceeds the original signing cap; retain this request".into(),
            ));
        }
        Ok(Receipt {
            transaction: document.transaction,
            fee: charged,
            valid_until: document.valid_until,
            duplicate: document.duplicate,
        })
    }

    /// Sum the largest unreserved outputs, up to `count`.
    pub async fn largest_outputs(&self, count: usize) -> Result<u64, WalletError> {
        self.largest_amounts(count)
            .await?
            .iter()
            .try_fold(0_u64, |total, amount| {
                total.checked_add(*amount).ok_or_else(|| {
                    WalletError::Answer("wallet output amount total overflows".into())
                })
            })
    }

    /// The `count` largest unreserved outputs, largest first.
    pub async fn largest_amounts(&self, count: usize) -> Result<Vec<u64>, WalletError> {
        let document = self.call("outputs", json!({"largest":count})).await?;
        if document.get("snapshot_complete").and_then(Value::as_bool) != Some(true) {
            return Err(WalletError::Answer(
                "wallet output inventory is incomplete".into(),
            ));
        }
        let mut amounts = Vec::new();
        let outputs = document
            .get("outputs")
            .and_then(Value::as_array)
            .ok_or_else(|| WalletError::Answer("wallet largest output page is missing".into()))?;
        if outputs.len() > count {
            return Err(WalletError::Answer(
                "wallet largest output page exceeds the requested count".into(),
            ));
        }
        for output in outputs {
            if output.get("reserved").and_then(Value::as_bool) == Some(true) {
                continue;
            }
            let amount = output
                .get("amount")
                .and_then(Value::as_str)
                .ok_or_else(|| WalletError::Answer("wallet output amount is missing".into()))?;
            amounts.push(atoms(amount)?);
        }
        amounts.sort_unstable_by(|a, b| b.cmp(a));
        amounts.truncate(count);
        Ok(amounts)
    }

    /// Merges the outputs of each wallet address into one; returns the transactions sent.
    /// `smallest_first` goes only to daemons whose status offers it.
    pub async fn compound(
        &self,
        fee: &str,
        max_open: Option<u64>,
        payout_amount: Option<u64>,
        smallest_first: bool,
    ) -> Result<Compounded, WalletError> {
        let mut parameters = json!({"fee": fee});
        if let Some(limit) = max_open {
            parameters["max_open_transactions"] = json!(limit);
        }
        if let Some(amount) = payout_amount {
            parameters["payout_amount"] = json!(crate::config::format_trai(amount));
        }
        if smallest_first {
            parameters["smallest_first"] = json!(true);
        }
        let document = self.call("compound", parameters).await?;
        let sent = document.get("transactions").and_then(Value::as_array);
        Ok(Compounded {
            sent: sent.map_or(0, Vec::len),
            transactions: sent
                .into_iter()
                .flatten()
                .filter_map(|sent| sent.get("transaction").and_then(Value::as_str))
                .map(str::to_owned)
                .collect(),
        })
    }

    /// Transaction IDs the daemon still tracks as pending.
    pub async fn pending_transactions(&self) -> Result<BTreeSet<String>, WalletError> {
        let document = self.call("pending", json!({})).await?;
        Ok(document
            .get("pending")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|row| row.get("transaction").and_then(Value::as_str))
            .map(str::to_owned)
            .collect())
    }
}

/// Transaction count and IDs reported by the daemon.
pub struct Compounded {
    pub sent: usize,
    pub transactions: Vec<String>,
}

fn atoms(text: &str) -> Result<u64, WalletError> {
    trai_atoms(text).map_err(|error| WalletError::Answer(format!("{text}: {error:#}")))
}

/// The transaction named by the daemon's expired-unused answer, if the text is exactly that answer.
fn expired_transaction(message: &str) -> Option<String> {
    let id = message
        .strip_prefix("original transaction ")?
        .strip_suffix(" expired provably unused; this request will not plan another payment")?;
    Hash384::from_hex(id)
        .map(|hash| hash.to_hex())
        .filter(|canonical| canonical == id)
}

/// Treat a malformed acknowledgement as an unresolved request.
async fn read_reply(mut response: reqwest::Response) -> Result<Vec<u8>, WalletError> {
    let oversized = || {
        WalletError::Answer(format!(
            "wallet response exceeds its {MAX_WALLET_RESPONSE_BYTES}-byte limit"
        ))
    };
    if response
        .content_length()
        .is_some_and(|length| length > MAX_WALLET_RESPONSE_BYTES as u64)
    {
        return Err(oversized());
    }
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| WalletError::Answer(error.to_string()))?
    {
        if chunk.len() > MAX_WALLET_RESPONSE_BYTES.saturating_sub(body.len()) {
            return Err(oversized());
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

#[cfg(test)]
#[path = "tests/wallet.rs"]
mod tests;
