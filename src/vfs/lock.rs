use sqlite_vfs::LockKind;

/// In-process SQLite lock state machine for a single logical database file.
#[derive(Debug, Default)]
pub struct FileLockTable {
    shared_count: usize,
    reserved: bool,
    pending: bool,
    exclusive: bool,
}

impl FileLockTable {
    pub fn is_reserved_or_higher(&self) -> bool {
        self.reserved || self.pending || self.exclusive
    }

    /// Attempt to transition a handle from `current` to `requested`.
    /// Returns `true` if the transition succeeded and the caller should update its lock state.
    pub fn transition(&mut self, db_name: &str, current: LockKind, requested: LockKind) -> bool {
        if current == requested {
            return true;
        }

        let acquired = match (current, requested) {
            (LockKind::None, LockKind::Shared) => {
                if self.pending || self.exclusive {
                    false
                } else {
                    self.shared_count += 1;
                    true
                }
            }
            (LockKind::Shared, LockKind::Reserved) => {
                if self.reserved || self.exclusive {
                    false
                } else {
                    self.reserved = true;
                    true
                }
            }
            (LockKind::Shared | LockKind::Reserved, LockKind::Pending) => {
                self.pending = true;
                true
            }
            (LockKind::Shared | LockKind::Reserved | LockKind::Pending, LockKind::Exclusive) => {
                if self.shared_count > 1 || self.exclusive {
                    self.pending = true;
                    false
                } else {
                    self.shared_count = 0;
                    self.reserved = false;
                    self.pending = false;
                    self.exclusive = true;
                    true
                }
            }
            (_, LockKind::None) => {
                match current {
                    LockKind::Shared => self.shared_count = self.shared_count.saturating_sub(1),
                    LockKind::Reserved => {
                        self.shared_count = self.shared_count.saturating_sub(1);
                        self.reserved = false;
                    }
                    LockKind::Pending => {
                        self.shared_count = self.shared_count.saturating_sub(1);
                        self.reserved = false;
                        self.pending = false;
                    }
                    LockKind::Exclusive => self.exclusive = false,
                    LockKind::None => {}
                }
                true
            }
            (LockKind::Exclusive | LockKind::Pending | LockKind::Reserved, LockKind::Shared) => {
                if current == LockKind::Exclusive {
                    self.exclusive = false;
                    self.shared_count += 1;
                }
                self.reserved = false;
                self.pending = false;
                true
            }
            _ => false,
        };

        tracing::trace!(
            db = db_name,
            ?current,
            ?requested,
            acquired,
            shared_count = self.shared_count,
            reserved = self.reserved,
            pending = self.pending,
            exclusive = self.exclusive,
            "VFS lock transition"
        );

        acquired
    }
}
