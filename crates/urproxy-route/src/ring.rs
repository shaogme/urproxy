use std::net::IpAddr;

use crate::EndpointId;

const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const PRIME: u64 = 0x100_0000_01b3;

/// Version 1 is a distribution function, not a keyed or cryptographic hash.
pub struct AffinityV1;

#[derive(Clone, Copy)]
struct Point {
    coordinate: u64,
    node: EndpointId,
    replica: u32,
}

pub(crate) struct Ring {
    points: Box<[Point]>,
}

impl AffinityV1 {
    fn feed(mut state: u64, bytes: &[u8]) -> u64 {
        for byte in bytes {
            state = (state ^ u64::from(*byte)).wrapping_mul(PRIME);
        }
        state
    }

    // FNV's adjacent binary suffixes alone cluster virtual nodes. Finalize both
    // key and point hashes identically after their distinct domain prefixes.
    fn finish(mut state: u64) -> u64 {
        state ^= state >> 33;
        state = state.wrapping_mul(0xff51_afd7_ed55_8ccd);
        state ^= state >> 33;
        state = state.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        state ^ (state >> 33)
    }

    pub fn client(ip: IpAddr) -> u64 {
        let state = Self::feed(OFFSET, b"urproxy:v1:ip:");
        let raw = match ip.to_canonical() {
            IpAddr::V4(addr) => Self::feed(Self::feed(state, &[4]), &addr.octets()),
            IpAddr::V6(addr) => Self::feed(Self::feed(state, &[6]), &addr.octets()),
        };
        Self::finish(raw)
    }

    fn point(node: &str, replica: u32) -> u64 {
        let state = Self::feed(OFFSET, b"urproxy:v1:node:");
        let state = Self::feed(state, &(node.len() as u16).to_be_bytes());
        let state = Self::feed(state, node.as_bytes());
        Self::finish(Self::feed(state, &replica.to_be_bytes()))
    }
}

impl Ring {
    pub(crate) fn new(names: &[String], replicas: u32) -> Self {
        let mut points = Vec::with_capacity(names.len() * replicas as usize);
        for (index, name) in names.iter().enumerate() {
            for replica in 0..replicas {
                points.push(Point {
                    coordinate: AffinityV1::point(name, replica),
                    node: EndpointId::from_index(index as u16),
                    replica,
                });
            }
        }
        points.sort_unstable_by(|a, b| {
            a.coordinate
                .cmp(&b.coordinate)
                .then_with(|| {
                    names[usize::from(a.node.index())].cmp(&names[usize::from(b.node.index())])
                })
                .then_with(|| a.replica.cmp(&b.replica))
        });
        Self {
            points: points.into_boxed_slice(),
        }
    }

    pub(crate) fn successors(&self, ip: IpAddr) -> impl Iterator<Item = EndpointId> + '_ {
        let coordinate = AffinityV1::client(ip);
        let pivot = self.points.partition_point(|p| p.coordinate < coordinate);
        let mut seen = [0u64; 16];
        self.points[pivot..]
            .iter()
            .chain(&self.points[..pivot])
            .filter_map(move |p| {
                let index = usize::from(p.node.index());
                let mask = 1u64 << (index % 64);
                let word = &mut seen[index / 64];
                if *word & mask != 0 {
                    return None;
                }
                *word |= mask;
                Some(p.node)
            })
    }
}
