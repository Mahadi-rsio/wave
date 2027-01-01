mod vfs;

use anyhow::Result;
use rusqlite::{params, Connection, OpenFlags};
use sqlite_vfs::register;
use tracing_subscriber::EnvFilter;
use vfs::{WaveVfs, PAGE_SIZE};

const VFS_NAME: &str = "wave_vfs";

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env().add_directive("wave=info".parse()?))
        .init();

    let nvme_dir = std::env::temp_dir().join("wave_nvme_m1");
    let _ = std::fs::remove_dir_all(&nvme_dir);
    let vfs = WaveVfs::new(&nvme_dir, 1024)?;

    // Register our custom VFS (not as default, so we explicitly verify VFS routing).
    register(VFS_NAME, vfs.clone(), false)?;
    tracing::info!(?nvme_dir, page_size = PAGE_SIZE, "Registered {VFS_NAME}");

    let db_name = "tenant_alpha.db";
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE;

    // 1. Open via WaveVfs, configure 16KB SQLite pages, create table & insert rows.
    {
        let conn = Connection::open_with_flags_and_vfs(db_name, flags, VFS_NAME)?;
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
        let conn = Connection::open_with_flags_and_vfs(db_name, flags, VFS_NAME)?;
        let mut stmt = conn.prepare("SELECT id, name, qty FROM items ORDER BY id")?;
        let rows: Vec<(i64, String, i64)> = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
            .collect::<std::result::Result<_, _>>()?;

        println!("Query results from {VFS_NAME} ({db_name}):");
        for (id, name, qty) in &rows {
            println!("  id={id}, name={name}, qty={qty}");
        }

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].1, "edge-widget");
        assert_eq!(rows[1].2, 128);
    }

    let nvme_file = nvme_dir.join(db_name);
    let nvme_bytes = std::fs::metadata(&nvme_file)?.len();
    println!(
        "Success! NVMe file {} size={} bytes, L1 cached 16KB pages={}",
        nvme_file.display(),
        nvme_bytes,
        vfs.cached_page_count()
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
        register(vfs_name, vfs.clone(), false)?;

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
