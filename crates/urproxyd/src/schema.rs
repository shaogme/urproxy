use std::net::SocketAddr;

use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Affinity {
    ClientIp,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Algorithm {
    RoundRobin,
    LeastConnections,
    ConsistentHash,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum EngineMode {
    Auto,
    Uring,
    Epoll,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum BufferMode {
    Auto,
    Pool,
    Provided,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Listener {
    pub address: SocketAddr,
    pub workers: usize,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Upstream {
    pub id: String,
    pub address: SocketAddr,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Balancing {
    pub algorithm: Algorithm,
    pub virtual_nodes: usize,
    pub hash_version: u16,
    pub affinity: Affinity,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Deadlines {
    pub connect_ms: u64,
    pub header_ms: u64,
    pub progress_ms: u64,
    pub exchange_ms: u64,
    pub idle_pool_ms: u64,
    pub pool_lifetime_ms: u64,
    pub pool_requests: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    pub clients_per_worker: usize,
    pub upstreams_per_worker: usize,
    pub active_per_node: usize,
    pub idle_per_node_per_worker: usize,
    pub blocks: usize,
    pub block_bytes: usize,
    pub head_bytes: usize,
    pub head_fields: usize,
    pub line_bytes: usize,
    pub body_bytes: u64,
    pub low_blocks: usize,
    pub high_blocks: usize,
    pub reserve_blocks: usize,
    pub op_slots: usize,
    pub control_slots: usize,
    pub payload_budget_bytes: usize,
    pub deadlines: Deadlines,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Health {
    pub interval_ms: u64,
    pub probe_timeout_ms: u64,
    pub cooldown_ms: u64,
    pub failures_to_open: u32,
    pub successes_to_close: u32,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Engine {
    pub mode: EngineMode,
    pub buffers: BufferMode,
    pub batch: usize,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Admin {
    pub address: SocketAddr,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileConfig {
    pub schema_version: u16,
    pub listener: Listener,
    pub upstreams: Vec<Upstream>,
    pub balancing: Balancing,
    pub limits: Limits,
    pub health: Health,
    pub engine: Engine,
    pub admin: Admin,
}
