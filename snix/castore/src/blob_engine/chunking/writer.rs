use std::pin::pin;

use pin_project_lite::pin_project;
use tokio::io::AsyncWrite;
use tonic::async_trait;
use tracing::Span;

use crate::{B3Digest, blobstore::BlobStore};

pin_project! {
/// Wrapper to implementing [crate::blobstore::Writer] for
/// [crate::blobstore::BlobWriter] (persisting [BlobMeta] in a [BlobStore])
pub(super) struct BlobWriterWrapper<BS>{
    inner: Option<(crate::blobstore::BlobWriter, BS)>
}
}

impl<BS> BlobWriterWrapper<BS> {
    pub fn new(blob_writer: crate::blobstore::BlobWriter, blob_service: BS) -> Self {
        Self {
            inner: Some((blob_writer, blob_service)),
        }
    }
}

impl<BS> AsyncWrite for BlobWriterWrapper<BS>
where
    BS: BlobStore,
{
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let (writer, _) = self.project().inner.as_mut().ok_or(std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            "writer closed",
        ))?;

        pin!(writer).poll_write(cx, buf)
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let (writer, _) = self.project().inner.as_mut().ok_or(std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            "writer closed",
        ))?;

        pin!(writer).poll_flush(cx)
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let (writer, _) = self.project().inner.as_mut().ok_or(std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            "writer closed",
        ))?;

        pin!(writer).poll_shutdown(cx)
    }
}

#[async_trait]
impl<BS: BlobStore> crate::blobstore::Writer for BlobWriterWrapper<BS> {
    #[tracing::instrument(skip_all, err, fields(blob.digest=tracing::field::Empty))]
    async fn close(&mut self) -> std::io::Result<B3Digest> {
        let (writer, blob_store) = self.inner.take().ok_or(std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            "writer closed",
        ))?;

        let (blob_meta, blob_digest) = writer.close().await?;

        Span::current().record("blob.digest", blob_digest.to_string());

        // A blob stored as one chunk shares that chunk's digest. Where the store resolves such
        // blobs implicitly there is nothing to persist: the chunk upload already made it exist.
        if blob_store.single_chunk_blobs_implicit() && blob_meta.is_single_chunk(&blob_digest) {
            return Ok(blob_digest);
        }

        // No existence check first: the put is idempotent, and checking costs the same round
        // trip (callers that can skip a whole upload check before they start writing).
        blob_store
            .put(&blob_digest, blob_meta)
            .await
            .map_err(std::io::Error::other)?;

        return Ok(blob_digest);
    }
}
