use std::{collections::HashSet, io::Read, net::SocketAddr, path::Path, str};

use toml::from_str;
use urproxy_io::StartupFile;
use urproxy_route::Selection;

use crate::schema::{Affinity, Algorithm, BufferMode, EngineMode, FileConfig};

const MAX_CONFIG_BYTES: u64 = 65_536;
const MAX_VIRTUAL_POINTS: usize = 1_048_576;

#[derive(Debug)]
pub struct Config {
    data: FileConfig,
    payload_bytes: usize,
}

impl Config {
    /// Reads at most the configured cap plus one sentinel byte, even if the
    /// file grows between stat and read. No DNS, sockets, or kernel probes.
    pub fn load(path: &Path) -> Result<Self, String> {
        let file = StartupFile::open(path).map_err(|err| format!("cannot open config: {err}"))?;
        let metadata = file
            .metadata()
            .map_err(|err| format!("cannot stat config: {err}"))?;
        if !metadata.is_file() || metadata.len() > MAX_CONFIG_BYTES {
            return Err("config must be a regular file of at most 65536 bytes".into());
        }
        let mut bytes = Vec::new();
        file.take(MAX_CONFIG_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|err| format!("cannot read config: {err}"))?;
        if bytes.len() as u64 > MAX_CONFIG_BYTES {
            return Err("config exceeds 65536 bytes".into());
        }
        let text = str::from_utf8(&bytes).map_err(|_| "config is not UTF-8")?;
        let data: FileConfig =
            from_str(text).map_err(|err| format!("invalid config: {}", err.message()))?;
        Self::validate(data)
    }

    fn validate(data: FileConfig) -> Result<Self, String> {
        if data.schema_version != 1 {
            return Err("unsupported schema_version".into());
        }
        if !(1..=256).contains(&data.listener.workers) || data.listener.address.port() == 0 {
            return Err("invalid listener workers or port".into());
        }
        if !data.admin.address.ip().is_loopback() || data.admin.address.port() == 0 {
            return Err("admin must use a loopback address and nonzero port".into());
        }
        if data.listener.address.port() == data.admin.address.port()
            && (data.listener.address.ip().is_unspecified()
                || data.listener.address.ip() == data.admin.address.ip())
        {
            return Err("listener and admin overlap".into());
        }
        Self::upstreams(&data)?;
        Self::timing(&data)?;
        let payload_bytes = Self::budget(&data)?;
        if matches!(data.engine.mode, EngineMode::Epoll)
            && matches!(data.engine.buffers, BufferMode::Provided)
        {
            return Err("provided buffers require a ring".into());
        }
        if !matches!(data.engine.batch, 32 | 64) || data.engine.batch > data.limits.op_slots {
            return Err("engine.batch must fit op_slots".into());
        }
        Ok(Self {
            data,
            payload_bytes,
        })
    }

    fn upstreams(data: &FileConfig) -> Result<(), String> {
        if data.balancing.hash_version != 1
            || !matches!(data.balancing.affinity, Affinity::ClientIp)
        {
            return Err("unsupported affinity or hash version".into());
        }
        if data.upstreams.is_empty() || data.upstreams.len() > 1024 {
            return Err("provide 1..=1024 upstreams".into());
        }
        let mut ids = HashSet::new();
        let mut addresses = HashSet::<SocketAddr>::new();
        for node in &data.upstreams {
            if node.id.is_empty()
                || node.id.len() > 64
                || !node
                    .id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            {
                return Err(
                    "upstream ID must be 1..=64 ASCII letters, digits, hyphens or underscores"
                        .into(),
                );
            }
            if node.address.port() == 0
                || node.address.ip().is_unspecified()
                || node.address.ip().is_multicast()
            {
                return Err("upstream must use a concrete unicast address and nonzero port".into());
            }
            if !ids.insert(&node.id) || !addresses.insert(node.address) {
                return Err("duplicate upstream ID or address".into());
            }
        }
        let points = data
            .balancing
            .virtual_nodes
            .checked_mul(data.upstreams.len())
            .ok_or("hash ring size overflow")?;
        if !(1..=MAX_VIRTUAL_POINTS).contains(&points) {
            return Err("virtual node count outside ring limit".into());
        }
        Ok(())
    }

    fn timing(data: &FileConfig) -> Result<(), String> {
        let t = &data.limits.deadlines;
        let h = &data.health;
        let durations = [
            t.connect_ms,
            t.header_ms,
            t.progress_ms,
            t.exchange_ms,
            t.idle_pool_ms,
            t.pool_lifetime_ms,
            h.interval_ms,
            h.probe_timeout_ms,
            h.cooldown_ms,
        ];
        if durations
            .iter()
            .any(|v| *v == 0 || v.checked_mul(1000).is_none())
        {
            return Err("deadline must be positive and representable in microseconds".into());
        }
        if t.pool_requests == 0
            || h.probe_timeout_ms > 5000
            || h.failures_to_open == 0
            || h.successes_to_close == 0
            || h.probe_timeout_ms > h.interval_ms
            || t.idle_pool_ms > t.pool_lifetime_ms
        {
            return Err("inconsistent pool or health limits".into());
        }
        Ok(())
    }

    fn budget(data: &FileConfig) -> Result<usize, String> {
        let l = &data.limits;
        let slots = l
            .clients_per_worker
            .checked_add(l.upstreams_per_worker)
            .ok_or("connection slots overflow")?;
        if l.clients_per_worker == 0
            || l.upstreams_per_worker == 0
            || slots >= 65536
            || l.clients_per_worker > 32767
            || l.active_per_node == 0
            || l.idle_per_node_per_worker > l.upstreams_per_worker
        {
            return Err("invalid connection slot or pool limits".into());
        }
        if !(2..=32768).contains(&l.blocks)
            || !l.blocks.is_power_of_two()
            || l.block_bytes == 0
            || i32::try_from(l.block_bytes).is_err()
            || l.head_bytes < 128
            || l.head_bytes > 1 << 20
            || l.head_fields > 256
            || l.head_fields == 0
            || l.line_bytes == 0
            || l.line_bytes > l.head_bytes
            || l.body_bytes == 0
        {
            return Err("invalid block, message, or header limits".into());
        }
        if l.low_blocks == 0
            || l.reserve_blocks == 0
            || l.reserve_blocks >= l.blocks
            || l.low_blocks >= l.high_blocks
            || l.high_blocks > (l.blocks - l.reserve_blocks) / 2
        {
            return Err(
                "require low < high <= (blocks - reserve) / 2 and a nonempty reserve".into(),
            );
        }
        if l.blocks - l.reserve_blocks < 2
            || l.op_slots > 32768
            || l.op_slots.saturating_sub(l.control_slots) < 5
            || l.control_slots < 3
            || l.control_slots >= l.op_slots
            || u32::try_from(l.op_slots).is_err()
        {
            return Err("op_slots must include separate data and control credits".into());
        }
        let pool = l
            .blocks
            .checked_mul(l.block_bytes)
            .ok_or("pool bytes overflow")?;
        if pool > 1 << 30 {
            return Err("driver pool exceeds one GiB per worker".into());
        }
        let admitted = l
            .clients_per_worker
            .min((l.blocks - l.reserve_blocks) / (2 * l.high_blocks))
            .min((l.op_slots - l.control_slots - 1) / 4);
        let scratch_count = (2 * admitted + 1).max(2 * l.clients_per_worker);
        let heads = scratch_count
            .checked_mul(l.head_bytes)
            .ok_or("scratch bytes overflow")?;
        let total = pool
            .checked_add(heads)
            .and_then(|n| n.checked_mul(data.listener.workers))
            .ok_or("worker bytes overflow")?;
        if total > l.payload_budget_bytes {
            return Err("pool plus header scratch exceeds payload budget".into());
        }
        Ok(total)
    }

    pub(crate) fn into_inner(self) -> FileConfig {
        self.data
    }

    pub fn summary(&self) -> String {
        let algorithm = match self.data.balancing.algorithm {
            Algorithm::RoundRobin => Selection::RoundRobin,
            Algorithm::LeastConnections => Selection::LeastConnections,
            Algorithm::ConsistentHash => Selection::ConsistentHash,
        };
        format!(
            "schema=1 workers={} upstreams={} balancing={} reserved_payload_bytes={} (not total RSS)",
            self.data.listener.workers,
            self.data.upstreams.len(),
            algorithm.name(),
            self.payload_bytes
        )
    }
}
