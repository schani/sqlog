//! Record formats of the two logs, each a zstd-compressed MessagePack document.
//!
//! The command log holds SQL transactions as submitted. The effect log holds, for a range of
//! command records, the pages they changed and the outcome of every transaction.

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use xxhash_rust::xxh3::Xxh3;

use super::vfs::{PAGE_SIZE, Page};

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Stmt {
    pub sql: String,
    #[serde(default)]
    pub params: Vec<Json>,
}

/// A transaction: statements executed atomically, in order, or JavaScript code. If a
/// statement fails or the code throws, nothing takes effect.
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct SqlTxn {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stmts: Vec<Stmt>,
    /// Runs instead of `stmts`, as a function body with `args` and `db` in scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub js: Option<String>,
    #[serde(default, skip_serializing_if = "Json::is_null")]
    pub args: Json,
}

/// One command record: a writer's batch of transactions.
#[derive(Serialize, Deserialize)]
pub struct CmdBatch {
    pub writer: u64,
    /// Increases with each batch a writer sends; a batch that lands twice runs once.
    pub batch_no: u64,
    pub txns: Vec<SqlTxn>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum TxnOutcome {
    /// `rows` are those of the last statement that returned rows; `result` is what JavaScript
    /// code returned.
    Committed {
        changes: u64,
        rows: Vec<Vec<Json>>,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "some_json")]
        result: Option<Json>,
    },
    Aborted { error: String },
}

fn some_json<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Json>, D::Error> {
    Json::deserialize(d).map(Some)
}

#[derive(Serialize, Deserialize, Clone)]
pub struct BatchOutcome {
    pub writer: u64,
    pub batch_no: u64,
    pub cmd_seq: u64,
    pub txns: Vec<TxnOutcome>,
}

/// A page in an effect: either its full contents, or XOR against the page's previous version.
#[derive(Serialize, Deserialize)]
pub struct PageDelta {
    pub pgno: u32,
    pub xor: bool,
    #[serde(with = "serde_bytes")]
    pub data: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
pub struct Effect {
    pub producer: u64,
    /// The version this effect applies to; it produces version `base + 1`.
    pub base: u64,
    /// Command records `cmd_from..cmd_to` are covered.
    pub cmd_from: u64,
    pub cmd_to: u64,
    pub db_pages: u32,
    pub pages: Vec<PageDelta>,
    pub outcomes: Vec<BatchOutcome>,
    /// Digest of the resulting pages, for comparing producers' results.
    pub digest: u64,
}

/// A record of the effect log other than a trim.
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
pub enum FxRecord {
    Effect(Effect),
    /// Announces a snapshot; changes nothing in the database.
    Snapshot(Manifest),
}

/// The database at `version`, in chunks on the snapshot log.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Manifest {
    pub writer: u64,
    pub version: u64,
    /// Command records covered at `version`.
    pub cmd_next: u64,
    pub db_pages: u32,
    /// The page store's digest at `version`.
    pub digest: u64,
    /// The chunks' positions on the snapshot log, in page order.
    pub chunks: Vec<u64>,
}

/// Consecutive pages of a snapshot, from `first_pgno` on.
#[derive(Serialize, Deserialize)]
pub struct SnapChunk {
    pub version: u64,
    pub first_pgno: u32,
    #[serde(with = "serde_bytes")]
    pub data: Vec<u8>,
}

pub fn encode<T: Serialize>(value: &T) -> Vec<u8> {
    let raw = rmp_serde::to_vec_named(value).expect("record encodes");
    zstd::encode_all(raw.as_slice(), 3).expect("zstd")
}

pub fn decode<T: DeserializeOwned>(bytes: &[u8]) -> anyhow::Result<T> {
    Ok(rmp_serde::from_slice(&zstd::decode_all(bytes)?)?)
}

/// Encodes `page` against `base`: XOR if that leaves most bytes zero, else in full.
pub fn delta(pgno: u32, page: &Page, base: Option<&Page>) -> PageDelta {
    if let Some(base) = base {
        let xor: Vec<u8> = page.iter().zip(base.iter()).map(|(a, b)| a ^ b).collect();
        if xor.iter().filter(|&&b| b != 0).count() < PAGE_SIZE / 2 {
            return PageDelta { pgno, xor: true, data: xor };
        }
    }
    PageDelta { pgno, xor: false, data: page.to_vec() }
}

/// Reconstructs a page from its delta and previous version.
pub fn undelta(d: &PageDelta, base: Option<&Page>) -> anyhow::Result<Page> {
    anyhow::ensure!(d.data.len() == PAGE_SIZE, "page {} has {} bytes", d.pgno, d.data.len());
    if !d.xor {
        return Ok(d.data.clone().into());
    }
    let base = base.ok_or_else(|| anyhow::anyhow!("XOR page {} has no base", d.pgno))?;
    Ok(d.data.iter().zip(base.iter()).map(|(a, b)| a ^ b).collect::<Vec<_>>().into())
}

pub fn digest(pages: &[(u32, Page)], db_pages: u32) -> u64 {
    let mut h = Xxh3::new();
    h.update(&db_pages.to_le_bytes());
    for (pgno, page) in pages {
        h.update(&pgno.to_le_bytes());
        h.update(page);
    }
    h.digest()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn txn_outcome_preserves_some_null_result() {
        for outcome in [
            TxnOutcome::Committed { changes: 1, rows: vec![], result: None },
            TxnOutcome::Committed { changes: 1, rows: vec![], result: Some(Json::Null) },
            TxnOutcome::Committed { changes: 2, rows: vec![], result: Some(serde_json::json!({ "ok": true })) },
            TxnOutcome::Aborted { error: "boom".into() },
        ] {
            let decoded: TxnOutcome = decode(&encode(&outcome)).unwrap();
            assert_eq!(decoded, outcome, "msgpack round-trip failed");
            let json_roundtrip: TxnOutcome = serde_json::from_str(&serde_json::to_string(&outcome).unwrap()).unwrap();
            assert_eq!(json_roundtrip, outcome, "json round-trip failed");
        }
    }
}
