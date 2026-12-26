//! Bounded LRU buffer pool for immutable copy-on-write pages.
use std::{
    collections::HashMap,
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write},
    sync::Arc,
};

pub const PAGE_SIZE: usize = 4096;
const HEADER: usize = 32;
const CHECKSUM: usize = PAGE_SIZE - 8;
const PAYLOAD: usize = CHECKSUM - HEADER;
pub(crate) const MAX_BLOB: usize = 64 * 1024 * 1024;
pub(crate) const CATALOG: u8 = 1;
pub(crate) const ROW: u8 = 2;
const PAGE_MAGIC: &[u8; 8] = b"RSQLPG01";
pub(crate) const FILE_MAGIC: &[u8; 8] = b"RSQLDB01";

#[derive(Debug, Clone, Copy, Default)]
pub struct BufferPoolStats {
    pub capacity: usize,
    pub resident_pages: usize,
    pub pinned_pages: usize,
    pub dirty_pages: usize,
    pub hits: u64,
    pub misses: u64,
    pub disk_reads: u64,
    pub disk_writes: u64,
    pub evictions: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Blob {
    pub head: u64,
    pub len: u64,
}

struct Frame {
    page: Arc<[u8; PAGE_SIZE]>,
    dirty: bool,
    used: u64,
}
pub(crate) struct PageGuard(Arc<[u8; PAGE_SIZE]>);
impl std::ops::Deref for PageGuard {
    type Target = [u8; PAGE_SIZE];
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

pub(crate) struct BufferPool {
    file: File,
    frames: HashMap<u64, Frame>,
    capacity: usize,
    clock: u64,
    next: u64,
    stats: BufferPoolStats,
    pub poisoned: bool,
    #[cfg(test)]
    pub fault: u8,
}

#[cfg(unix)]
impl Drop for BufferPool {
    fn drop(&mut self) {
        // A concurrently spawned child can share this open file description
        // until exec. Closing just our descriptor would leave the lock held
        // during that window, even after the last transaction/cursor exited.
        let _ = self.file.unlock();
    }
}

pub(crate) fn corrupt(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}
pub(crate) fn checksum(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf29ce484222325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x100000001b3)
    })
}
fn seal(page: &mut [u8; PAGE_SIZE]) {
    let hash = checksum(&page[..CHECKSUM]);
    page[CHECKSUM..].copy_from_slice(&hash.to_le_bytes());
}
fn verify(page: &[u8; PAGE_SIZE]) -> io::Result<()> {
    if checksum(&page[..CHECKSUM]) != u64_at(page, CHECKSUM) {
        return Err(corrupt("page checksum mismatch"));
    }
    Ok(())
}
pub(crate) fn u64_at(page: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(
        page[offset..offset + 8]
            .try_into()
            .expect("fixed page field"),
    )
}

impl BufferPool {
    pub fn new(file: File, capacity: usize) -> io::Result<Self> {
        if !(1..=16384).contains(&capacity) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "buffer_pages must be between 1 and 16384",
            ));
        }
        let len = file.metadata()?.len();
        Ok(Self {
            file,
            frames: HashMap::new(),
            capacity,
            clock: 0,
            next: len.div_ceil(PAGE_SIZE as u64).max(2),
            stats: BufferPoolStats::default(),
            poisoned: false,
            #[cfg(test)]
            fault: 0,
        })
    }
    fn healthy(&self) -> io::Result<()> {
        if self.poisoned {
            Err(io::Error::other(
                "page pool is unusable; reopen the database",
            ))
        } else {
            Ok(())
        }
    }
    pub fn stats(&self) -> BufferPoolStats {
        BufferPoolStats {
            capacity: self.capacity,
            resident_pages: self.frames.len(),
            pinned_pages: self
                .frames
                .values()
                .filter(|f| Arc::strong_count(&f.page) > 1)
                .count(),
            dirty_pages: self.frames.values().filter(|f| f.dirty).count(),
            ..self.stats
        }
    }
    fn offset(id: u64) -> io::Result<u64> {
        id.checked_mul(PAGE_SIZE as u64)
            .ok_or_else(|| corrupt("page offset overflow"))
    }
    fn write_page(&mut self, id: u64, page: &[u8; PAGE_SIZE]) -> io::Result<()> {
        #[cfg(test)]
        if self.fault == 8 && id >= 2 {
            self.file.seek(SeekFrom::Start(Self::offset(id)?))?;
            self.file.write_all(&page[..PAGE_SIZE / 2])?;
            self.file.sync_all()?;
            std::process::exit(88);
        }
        #[cfg(test)]
        if self.fault == 1 {
            self.poisoned = true;
            return Err(io::Error::other("injected page write failure"));
        }
        let result = (|| {
            self.file.seek(SeekFrom::Start(Self::offset(id)?))?;
            self.file.write_all(page)
        })();
        if result.is_err() {
            self.poisoned = true;
        } else {
            self.stats.disk_writes += 1;
        }
        result
    }
    fn room(&mut self) -> io::Result<()> {
        if self.frames.len() < self.capacity {
            return Ok(());
        }
        let id = self
            .frames
            .iter()
            .filter(|(_, f)| Arc::strong_count(&f.page) == 1)
            .min_by_key(|(_, f)| f.used)
            .map(|(id, _)| *id)
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::WouldBlock, "all buffer frames are pinned")
            })?;
        let frame = &self.frames[&id];
        if frame.dirty {
            let page = frame.page.clone();
            self.write_page(id, &page)?;
        }
        self.frames.remove(&id);
        self.stats.evictions += 1;
        Ok(())
    }
    pub fn pin(&mut self, id: u64) -> io::Result<PageGuard> {
        self.healthy()?;
        self.clock = self.clock.saturating_add(1);
        if let Some(frame) = self.frames.get_mut(&id) {
            self.stats.hits += 1;
            frame.used = self.clock;
            return Ok(PageGuard(frame.page.clone()));
        }
        if id < 2 || id >= self.next {
            return Err(corrupt("invalid data page ID"));
        }
        self.room()?;
        self.stats.misses += 1;
        let mut page = [0; PAGE_SIZE];
        let result = (|| {
            self.file.seek(SeekFrom::Start(Self::offset(id)?))?;
            self.file.read_exact(&mut page)?;
            verify(&page)?;
            if &page[..8] != PAGE_MAGIC || u64_at(&page, 8) != id {
                return Err(corrupt("data page identity mismatch"));
            }
            Ok(())
        })();
        if let Err(error) = result {
            self.poisoned = true;
            return Err(error);
        }
        self.stats.disk_reads += 1;
        let page = Arc::new(page);
        self.frames.insert(
            id,
            Frame {
                page: page.clone(),
                dirty: false,
                used: self.clock,
            },
        );
        Ok(PageGuard(page))
    }
    pub fn append(&mut self, bytes: &[u8], kind: u8) -> io::Result<Blob> {
        self.healthy()?;
        if bytes.is_empty() || bytes.len() > MAX_BLOB {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "encoded record exceeds the 64 MiB blob limit",
            ));
        }
        let count = bytes.len().div_ceil(PAYLOAD) as u64;
        let head = self.next;
        let end = head
            .checked_add(count)
            .ok_or_else(|| corrupt("page ID overflow"))?;
        Self::offset(end)?;
        for (i, chunk) in bytes.chunks(PAYLOAD).enumerate() {
            self.room()?;
            let id = head + i as u64;
            let mut page = [0; PAGE_SIZE];
            page[..8].copy_from_slice(PAGE_MAGIC);
            page[8..16].copy_from_slice(&id.to_le_bytes());
            page[16..24].copy_from_slice(&(if id + 1 == end { 0 } else { id + 1 }).to_le_bytes());
            page[24..28].copy_from_slice(&(chunk.len() as u32).to_le_bytes());
            page[28] = kind;
            page[HEADER..HEADER + chunk.len()].copy_from_slice(chunk);
            seal(&mut page);
            self.clock = self.clock.saturating_add(1);
            self.frames.insert(
                id,
                Frame {
                    page: Arc::new(page),
                    dirty: true,
                    used: self.clock,
                },
            );
            self.next = id + 1;
        }
        Ok(Blob {
            head,
            len: bytes.len() as u64,
        })
    }
    pub fn read(&mut self, blob: Blob, kind: u8) -> io::Result<Vec<u8>> {
        self.healthy()?;
        let result = self.read_inner(blob, kind);
        if let Err(e) = &result
            && e.kind() != io::ErrorKind::WouldBlock
        {
            self.poisoned = true;
        }
        result
    }
    fn read_inner(&mut self, blob: Blob, kind: u8) -> io::Result<Vec<u8>> {
        let len = usize::try_from(blob.len).map_err(|_| corrupt("blob length overflow"))?;
        if len == 0 || len > MAX_BLOB {
            return Err(corrupt("invalid blob length"));
        }
        let mut result = Vec::with_capacity(len);
        let mut id = blob.head;
        while result.len() < len {
            let page = self.pin(id)?;
            let used = u32::from_le_bytes(page[24..28].try_into().unwrap()) as usize;
            if page[28] != kind || used != (len - result.len()).min(PAYLOAD) {
                return Err(corrupt("invalid page kind or fragment length"));
            }
            result.extend_from_slice(&page[HEADER..HEADER + used]);
            id = u64_at(&*page, 16);
        }
        if id != 0 {
            return Err(corrupt("invalid blob chain termination"));
        }
        Ok(result)
    }
    pub fn flush(&mut self) -> io::Result<()> {
        self.healthy()?;
        let dirty: Vec<_> = self
            .frames
            .iter()
            .filter(|(_, f)| f.dirty)
            .map(|(id, f)| (*id, f.page.clone()))
            .collect();
        for (id, page) in dirty {
            self.write_page(id, &page)?;
            self.frames.get_mut(&id).unwrap().dirty = false;
        }
        self.sync()
    }
    fn sync(&mut self) -> io::Result<()> {
        if let Err(e) = self.file.sync_all() {
            self.poisoned = true;
            return Err(e);
        }
        Ok(())
    }
    pub fn publish(&mut self, generation: u64, blob: Blob, slot: u64) -> io::Result<()> {
        self.healthy()?;
        #[cfg(test)]
        if self.fault == 4 {
            std::process::exit(88);
        }
        #[cfg(test)]
        if self.fault == 2 {
            self.poisoned = true;
            return Err(io::Error::other("injected pre-publication failure"));
        }
        let mut page = [0; PAGE_SIZE];
        page[..8].copy_from_slice(FILE_MAGIC);
        page[8..12].copy_from_slice(&1u32.to_le_bytes());
        page[12..16].copy_from_slice(&(PAGE_SIZE as u32).to_le_bytes());
        page[16..24].copy_from_slice(&generation.to_le_bytes());
        page[24..32].copy_from_slice(&blob.head.to_le_bytes());
        page[32..40].copy_from_slice(&blob.len.to_le_bytes());
        seal(&mut page);
        #[cfg(test)]
        if self.fault == 5 {
            self.file.seek(SeekFrom::Start(Self::offset(slot)?))?;
            self.file.write_all(&page[..PAGE_SIZE / 2])?;
            self.file.sync_all()?;
            std::process::exit(88);
        }
        self.write_page(slot, &page)?;
        #[cfg(test)]
        if self.fault == 6 {
            std::process::exit(88);
        }
        #[cfg(test)]
        if self.fault == 3 {
            self.poisoned = true;
            return Err(io::Error::other("injected post-publication failure"));
        }
        self.sync()?;
        #[cfg(test)]
        if self.fault == 7 {
            std::process::exit(88);
        }
        Ok(())
    }
    pub fn root(&mut self, slot: u64) -> io::Result<(u64, Blob)> {
        let mut page = [0; PAGE_SIZE];
        self.file.seek(SeekFrom::Start(Self::offset(slot)?))?;
        self.file.read_exact(&mut page)?;
        if &page[..8] != FILE_MAGIC {
            return Err(corrupt("not a database file"));
        }
        verify(&page)?;
        let version = u32::from_le_bytes(page[8..12].try_into().unwrap());
        if version != 1 {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!("unsupported database version {version}"),
            ));
        }
        if u32::from_le_bytes(page[12..16].try_into().unwrap()) != PAGE_SIZE as u32 {
            return Err(corrupt("invalid page size"));
        }
        let generation = u64_at(&page, 16);
        if generation != 0 && generation % 2 != slot {
            return Err(corrupt("commit root in wrong slot"));
        }
        Ok((
            generation,
            Blob {
                head: u64_at(&page, 24),
                len: u64_at(&page, 32),
            },
        ))
    }
}
