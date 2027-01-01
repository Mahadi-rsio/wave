use std::path::PathBuf;

/// Runtime configuration for the Wave SQLite node.
#[derive(Debug, Clone)]
pub struct WaveConfig {
    /// Local NVMe directory used for L2 page storage and active tenant files.
    pub nvme_dir: PathBuf,
    /// Maximum number of 16KB pages cached in L1 RAM (`moka` LRU).
    pub l1_max_pages: u64,
    /// Registered SQLite VFS name.
    pub vfs_name: String,
}

impl Default for WaveConfig {
    fn default() -> Self {
        Self {
            nvme_dir: std::env::temp_dir().join("wave_nvme"),
            l1_max_pages: 4096, // 4096 * 16KB = 64MB default L1 RAM cache
            vfs_name: "wave_vfs".to_string(),
        }
    }
}

impl WaveConfig {
    /// Load configuration from environment variables, falling back to sensible defaults.
    pub fn from_env() -> Self {
        let defaults = Self::default();

        let nvme_dir = std::env::var("WAVE_NVME_DIR")
            .map(PathBuf::from)
            .unwrap_or(defaults.nvme_dir);

        let l1_max_pages = std::env::var("WAVE_L1_MAX_PAGES")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(defaults.l1_max_pages);

        let vfs_name = std::env::var("WAVE_VFS_NAME").unwrap_or(defaults.vfs_name);

        Self {
            nvme_dir,
            l1_max_pages,
            vfs_name,
        }
    }
}
