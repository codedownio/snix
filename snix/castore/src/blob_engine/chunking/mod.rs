use tonic::async_trait;
use typed_builder::TypedBuilder;

use crate::{
    B3Digest,
    blob_engine::BlobEngine,
    blobstore::{self, BlobMeta, BlobReader, BlobStore, BlobWriter},
    chunkstore::{self, Chunk, ChunkStore},
};

mod writer;
use writer::BlobWriterWrapper;

/// A BlobEngine that will first query [BlobStore]
/// to retrieve more granular chunking,
/// then use the [ChunkStore] to render the blob.
#[derive(TypedBuilder)]
pub struct ChunkingBlobEngine<BS, CS> {
    /// [BlobStore] that's used.
    blob_store: BS,

    /// Used [ChunkStore].
    chunk_store: CS,

    /// How many chunks to fetch in parallel for each reader
    #[builder(default = 32)]
    fetch_concurrency: usize,

    /// How many chunk writes to do in parallel for each writer
    #[builder(default = 32)]
    upload_concurrency: usize,

    /// The average chunk size to use when chunking writes, unless the [ChunkStore] states a
    /// preference (see [ChunkStore::preferred_avg_chunk_size]).
    /// Uses half of that as minimum, and double as maximum.
    #[builder(default=256 * 1024)]
    avg_chunk_size: u32,
}

impl<BS, CS: ChunkStore> ChunkingBlobEngine<BS, CS> {
    /// The average chunk size in effect: the chunk store's preference, or else our own.
    fn avg_chunk_size(&self) -> u32 {
        self.chunk_store
            .preferred_avg_chunk_size()
            .unwrap_or(self.avg_chunk_size)
    }
}

#[async_trait]
impl<BS, CS> BlobEngine for ChunkingBlobEngine<BS, CS>
where
    BS: BlobStore,
    CS: ChunkStore + Clone + 'static,
{
    #[tracing::instrument(skip_all, fields(blob_digest=%digest, blob.size_hint=size_hint))]
    async fn has(&self, digest: &B3Digest, size_hint: Option<u64>) -> Result<bool, super::Error> {
        // With implicit single-chunk blobs, a blob too small to have been chunked exists
        // exactly if its chunk does, so the chunk store alone can answer.
        if self.blob_store.single_chunk_blobs_implicit()
            && let Some(size_hint) = size_hint
            && size_hint < (self.avg_chunk_size() as u64) / 2
        {
            return Ok(self
                .chunk_store
                .has(digest)
                .await
                .map_err(Error::Chunkstore)?);
        }
        Ok(self
            .blob_store
            .has(digest)
            .await
            .map_err(Error::Blobstore)?)
    }

    #[tracing::instrument(skip_all, fields(blob_digest=%digest, blob.size_hint=size_hint))]
    async fn open_read(
        &self,
        digest: &B3Digest,
        size_hint: Option<u64>,
    ) -> Result<Option<Box<dyn crate::blobstore::Reader + 'static>>, super::Error> {
        // If the size_hint suggests it's smaller than min_size,
        // check chunk_store first before falling back to blob_store.
        // We still need to check there as chunking parameters might have changed.
        if let Some(size_hint) = size_hint
            && size_hint < (self.avg_chunk_size() as u64) / 2
            && let Some(chunk) = self
                .chunk_store
                .get(digest)
                .await
                .map_err(Error::Chunkstore)?
        {
            return Ok(Some(Box::new(BlobReader::<CS>::from_single_chunk(chunk))
                as Box<dyn crate::blobstore::Reader>));
        }
        Ok(self
            .blob_store
            .get(digest)
            .await
            .map_err(Error::Blobstore)?
            .map(|blob_meta| {
                Box::new(BlobReader::from_blob_meta(
                    blob_meta,
                    self.chunk_store.clone(),
                    self.fetch_concurrency,
                )) as Box<dyn crate::blobstore::Reader>
            }))
    }

    async fn open_write<'a>(&'a self) -> Box<dyn crate::blobstore::Writer + 'a> {
        let blob_writer = BlobWriter::new(
            self.chunk_store.clone(),
            self.avg_chunk_size(),
            self.upload_concurrency,
        );

        Box::new(BlobWriterWrapper::new(blob_writer, &self.blob_store))
            as Box<dyn crate::blobstore::Writer>
    }

    #[tracing::instrument(skip_all, err, fields(blob.size = data.len()))]
    async fn put(&self, data: bytes::Bytes) -> std::io::Result<B3Digest> {
        // A blob below the chunker's minimum chunk size always comes out as exactly one chunk
        // (itself), so upload it as that directly. Going through a writer would set up a pipe,
        // an upload task and a chunker with a maximum-chunk-sized buffer for each such blob,
        // which dominates the cost of ingesting many small files.
        // (The empty blob has no chunks at all, and is left to the writer.)
        if data.is_empty() || data.len() as u64 >= (self.avg_chunk_size() as u64) / 2 {
            use tokio::io::AsyncWriteExt;

            let mut writer = self.open_write().await;
            writer.write_all(&data).await?;
            return writer.close().await;
        }

        let size = data.len() as u64;
        let digest = self
            .chunk_store
            .put(Chunk::from(data))
            .await
            .map_err(std::io::Error::other)?;

        if !self.blob_store.single_chunk_blobs_implicit() {
            self.blob_store
                .put(&digest, BlobMeta::from_digests_and_sizes([(digest, size)]))
                .await
                .map_err(std::io::Error::other)?;
        }

        Ok(digest)
    }
}

#[derive(thiserror::Error, Debug)]
enum Error {
    #[error("querying blobstore: {0}")]
    Blobstore(blobstore::Error),
    #[error("querying chunkstore: {0}")]
    Chunkstore(chunkstore::Error),
}

impl From<Error> for super::Error {
    fn from(value: Error) -> Self {
        Self(value.into())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use tokio::io::AsyncWriteExt;
    use tonic::async_trait;

    use super::ChunkingBlobEngine;
    use crate::{
        B3Digest,
        blob_engine::BlobEngine,
        blobstore::{self, BlobMeta, BlobStore, memory::MemoryBlobStore},
        chunkstore::memory::MemoryChunkStore,
        fixtures::{HELLOWORLD_BLOB_CONTENTS, HELLOWORLD_BLOB_DIGEST},
    };

    /// A [MemoryBlobStore] that counts the requests it gets, and can claim to resolve
    /// single-chunk blobs implicitly.
    #[derive(Clone, Default)]
    struct CountingBlobStore {
        inner: MemoryBlobStore,
        implicit: bool,
        has_calls: Arc<AtomicUsize>,
        put_calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl BlobStore for CountingBlobStore {
        async fn get(&self, digest: &B3Digest) -> Result<Option<BlobMeta>, blobstore::Error> {
            self.inner.get(digest).await
        }
        async fn has(&self, digest: &B3Digest) -> Result<bool, blobstore::Error> {
            self.has_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.has(digest).await
        }
        async fn put(
            &self,
            digest: &B3Digest,
            blob_meta: BlobMeta,
        ) -> Result<(), blobstore::Error> {
            self.put_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.put(digest, blob_meta).await
        }
        fn single_chunk_blobs_implicit(&self) -> bool {
            self.implicit
        }
    }

    fn engine(
        implicit: bool,
        avg_chunk_size: u32,
    ) -> (
        ChunkingBlobEngine<CountingBlobStore, MemoryChunkStore>,
        CountingBlobStore,
    ) {
        let blob_store = CountingBlobStore {
            implicit,
            ..Default::default()
        };
        let engine = ChunkingBlobEngine::builder()
            .blob_store(blob_store.clone())
            .chunk_store(MemoryChunkStore::default())
            .avg_chunk_size(avg_chunk_size)
            .build();
        (engine, blob_store)
    }

    async fn write(engine: &impl BlobEngine, data: &[u8]) -> B3Digest {
        let mut w = engine.open_write().await;
        w.write_all(data).await.unwrap();
        w.close().await.unwrap()
    }

    /// Closing a writer persists the [BlobMeta] with one put, and no existence check before it.
    #[tokio::test]
    async fn close_puts_without_checking_first() {
        let (engine, blob_store) = engine(false, 256 * 1024);
        let digest = write(&engine, HELLOWORLD_BLOB_CONTENTS).await;

        assert_eq!(digest, *HELLOWORLD_BLOB_DIGEST);
        assert_eq!(blob_store.has_calls.load(Ordering::SeqCst), 0);
        assert_eq!(blob_store.put_calls.load(Ordering::SeqCst), 1);
        assert!(engine.has(&digest, None).await.unwrap());
    }

    /// With implicit single-chunk blobs, a small blob never touches the blob store: not when
    /// written, and not when checked for with a size hint.
    #[tokio::test]
    async fn implicit_single_chunk_blob_skips_the_blob_store() {
        let (engine, blob_store) = engine(true, 256 * 1024);
        let size = Some(HELLOWORLD_BLOB_CONTENTS.len() as u64);

        assert!(!engine.has(&HELLOWORLD_BLOB_DIGEST, size).await.unwrap());
        let digest = write(&engine, HELLOWORLD_BLOB_CONTENTS).await;
        assert!(engine.has(&digest, size).await.unwrap());

        assert_eq!(digest, *HELLOWORLD_BLOB_DIGEST);
        assert_eq!(blob_store.has_calls.load(Ordering::SeqCst), 0);
        assert_eq!(blob_store.put_calls.load(Ordering::SeqCst), 0);
    }

    /// `put` of a small blob stores it as one chunk and registers it, same as writing it would.
    #[tokio::test]
    async fn put_small_blob() {
        let (engine, blob_store) = engine(false, 256 * 1024);
        let digest = engine
            .put(bytes::Bytes::from_static(HELLOWORLD_BLOB_CONTENTS))
            .await
            .unwrap();

        assert_eq!(digest, *HELLOWORLD_BLOB_DIGEST);
        assert_eq!(blob_store.put_calls.load(Ordering::SeqCst), 1);
        assert!(engine.has(&digest, None).await.unwrap());

        let mut read = Vec::new();
        let mut reader = engine.open_read(&digest, None).await.unwrap().unwrap();
        tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut read)
            .await
            .unwrap();
        assert_eq!(read, HELLOWORLD_BLOB_CONTENTS);
    }

    /// `put` of a small blob into an implicit store is the chunk upload and nothing else.
    #[tokio::test]
    async fn put_small_blob_implicit() {
        let (engine, blob_store) = engine(true, 256 * 1024);
        let digest = engine
            .put(bytes::Bytes::from_static(HELLOWORLD_BLOB_CONTENTS))
            .await
            .unwrap();

        assert_eq!(digest, *HELLOWORLD_BLOB_DIGEST);
        assert_eq!(blob_store.put_calls.load(Ordering::SeqCst), 0);
        assert!(
            engine
                .has(&digest, Some(HELLOWORLD_BLOB_CONTENTS.len() as u64))
                .await
                .unwrap()
        );
    }

    /// `put` of a blob large enough to be chunked, or of the empty blob, gives the same result
    /// as writing it.
    #[tokio::test]
    async fn put_large_and_empty_blobs_match_a_writer() {
        let (engine, _) = engine(false, 512);
        let data: Vec<u8> = (0..64 * 1024u32).flat_map(|i| i.to_le_bytes()).collect();

        let written = write(&engine, &data).await;
        assert_eq!(engine.put(data.into()).await.unwrap(), written);
        assert_eq!(
            engine.put(bytes::Bytes::new()).await.unwrap(),
            B3Digest::EMPTY
        );
    }

    /// A blob that ends up as several chunks is still registered in an implicit store, and a
    /// size hint too large to rule chunking out is still answered by the blob store.
    #[tokio::test]
    async fn implicit_store_still_gets_multi_chunk_blobs() {
        let (engine, blob_store) = engine(true, 512);
        let data: Vec<u8> = (0..64 * 1024u32).flat_map(|i| i.to_le_bytes()).collect();
        let size = Some(data.len() as u64);

        let digest = write(&engine, &data).await;

        assert_eq!(blob_store.put_calls.load(Ordering::SeqCst), 1);
        assert!(engine.has(&digest, size).await.unwrap());
        assert_eq!(blob_store.has_calls.load(Ordering::SeqCst), 1);
    }
}
