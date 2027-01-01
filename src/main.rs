use anyhow::Result;
use rusqlite::{params, Connection, OpenFlags};
use tracing_subscriber::EnvFilter;
use wave::config::WaveConfig;
use wave::vfs::{WaveVfs, PAGE_SIZE};

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("wave=debug"));

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(true)
        .with_thread_ids(true)
        .with_line_number(true)
        .init();
}

fn main() -> Result<()> {
    init_tracing();

    let mut config = WaveConfig::from_env();
    // Keep Milestone 1 demo self-contained and idempotent under /tmp.
    config.nvme_dir = std::env::temp_dir().join("wave_nvme_m1");
    let _ = std::fs::remove_dir_all(&config.nvme_dir);

    tracing::info!(?config, page_size = PAGE_SIZE, "Starting Wave Milestone 1");

    let vfs = WaveVfs::new(&config.nvme_dir, config.l1_max_pages)?;
    vfs.clone().register(&config.vfs_name, false)?;

    let db_name = "tenant_alpha.db";
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE;

    // 1. Open via WaveVfs, configure 16KB SQLite pages, create table & insert rows.
    {
        let conn = Connection::open_with_flags_and_vfs(db_name, flags, &config.vfs_name)?;
        conn.pragma_update(None, "page_size", PAGE_SIZE as i64)?;
        conn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS items (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                qty INTEGER NOT NULL
            );
            ",
        )?;

        conn.execute(
            "INSERT INTO items (name, qty) VALUES (?1, ?2)",
            params!["edge-widget", 42],
        )?;
        conn.execute(
            "INSERT INTO items (name, qty) VALUES (?1, ?2)",
            params!["r2-segment", 128],
        )?;

        let actual_page_size: i64 = conn.pragma_query_value(None, "page_size", |r| r.get(0))?;
        assert_eq!(actual_page_size, PAGE_SIZE as i64);
        tracing::info!(actual_page_size, "Verified SQLite 16KB page_size");
    }

    // 2. Re-open the same DB through WaveVfs and verify persistence + reads.
    {
        let conn = Connection::open_with_flags_and_vfs(db_name, flags, &config.vfs_name)?;
        let mut stmt = conn.prepare("SELECT id, name, qty FROM items ORDER BY id")?;
        let rows: Vec<(i64, String, i64)> = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
            .collect::<std::result::Result<_, _>>()?;

        println!("Query results from {} ({db_name}):", config.vfs_name);
        for (id, name, qty) in &rows {
            println!("  id={id}, name={name}, qty={qty}");
        }

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].1, "edge-widget");
        assert_eq!(rows[1].2, 128);
    }

    let nvme_file = config.nvme_dir.join(db_name);
    let nvme_bytes = std::fs::metadata(&nvme_file)?.len();
    tracing::info!(
        nvme_file = %nvme_file.display(),
        nvme_bytes,
        l1_cached_pages = vfs.cached_page_count(),
        "Milestone 1 verification complete"
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vfs_create_insert_select_roundtrip() -> Result<()> {
        let nvme_dir = std::env::temp_dir().join(format!("wave_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&nvme_dir);

        let vfs = WaveVfs::new(&nvme_dir, 256)?;
        let vfs_name = "wave_vfs_test";
        vfs.clone().register(vfs_name, false)?;

        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE;
        let conn = Connection::open_with_flags_and_vfs("tenant_test.db", flags, vfs_name)?;
        conn.pragma_update(None, "page_size", PAGE_SIZE as i64)?;
        conn.execute_batch("CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT NOT NULL);")?;
        conn.execute("INSERT INTO kv (k, v) VALUES ('hello', 'wave')", [])?;
        drop(conn);

        let conn2 = Connection::open_with_flags_and_vfs("tenant_test.db", flags, vfs_name)?;
        let val: String = conn2.query_row("SELECT v FROM kv WHERE k = 'hello'", [], |r| r.get(0))?;
        assert_eq!(val, "wave");

        let _ = std::fs::remove_dir_all(&nvme_dir);
        Ok(())
    }
}
