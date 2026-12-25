//! Pure SQL helpers for Amazon Redshift: identifier quoting and the client token of a request.

use sha2::{Digest, Sha256};

/// Maximum `VARCHAR` length in Amazon Redshift.
pub const REDSHIFT_MAX_VARCHAR: usize = 65_535;

/// Write mode for a stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteMode {
    Append,
    Overwrite,
    DedupAppend,
    DedupHistory,
}

/// Quote a Redshift SQL identifier with double quotes, escaping embedded `"` as `""`.
pub fn quote_ident(ident: &str) -> String {
    let escaped = ident.replace('"', "\"\"");
    format!("\"{escaped}\"")
}

/// Format a schema-qualified Redshift table name `"schema"."table"`.
pub fn qualified_table(schema: &str, table: &str) -> String {
    format!("{}.{}", quote_ident(schema), quote_ident(table))
}

/// Derive a deterministic `ClientToken` (36-char UUID-like string) from `run_key`.
pub fn client_token_for_run(run_key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(run_key.as_bytes());
    let digest = hasher.finalize();
    let hex_str = hex_encode(&digest[..16]);
    format!(
        "{}-{}-{}-{}-{}",
        &hex_str[0..8],
        &hex_str[8..12],
        &hex_str[12..16],
        &hex_str[16..20],
        &hex_str[20..32]
    )
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}
