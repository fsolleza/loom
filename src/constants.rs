const K: usize = 1024;
const M: usize = K * 1024;
const G: usize = M * 1024;

pub const CHUNK_SZ: usize = 64 * K;
pub const BLOCK_SZ: usize = 64 * M;
pub const FILE_SZ: usize = G;
pub const PARTITIONS: usize = 1;

pub const BLOCKS_PER_FILE: usize = FILE_SZ / BLOCK_SZ;
