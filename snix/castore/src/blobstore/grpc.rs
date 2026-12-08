//! A gRPC client implementation.

use std::sync::Arc;

use tonic::{Code, async_trait};
use tracing::instrument;

use crate::{
    B3Digest,
    blobstore::{BlobMeta, BlobStore},
    composition::{CompositionContext, ServiceBuilder},
    proto::{self, GetBlobRequest, GetBlobResponse, PutBlobRequest, StatBlobRequest},
};

/// Connects to a (remote) snix-castore BlobStoreService over gRPC.
#[derive(Clone)]
pub struct GrpcBlobStore<T> {
    instance_name: String,
    /// The internal reference to a gRPC client.
    /// Cloning it is cheap, and it internally handles concurrent requests.
    client: proto::blob_store_service_client::BlobStoreServiceClient<T>,
    /// See [BlobStore::single_chunk_blobs_implicit].
    single_chunk_blobs_implicit: bool,
}

impl<T> GrpcBlobStore<T> {
    /// Declare that the remote resolves single-chunk blobs implicitly
    /// (see [BlobStore::single_chunk_blobs_implicit]).
    pub fn with_single_chunk_blobs_implicit(mut self, implicit: bool) -> Self {
        self.single_chunk_blobs_implicit = implicit;
        self
    }

    /// construct a [GrpcBlobStore] from a [proto::blob_store_service_client::BlobStoreServiceClient].
    pub fn from_client(
        instance_name: String,
        client: proto::blob_store_service_client::BlobStoreServiceClient<T>,
    ) -> Self {
        Self {
            instance_name,
            client,
            single_chunk_blobs_implicit: false,
        }
    }
}
#[async_trait]
impl<T> BlobStore for GrpcBlobStore<T>
where
    T: tonic::client::GrpcService<tonic::body::Body> + Send + Sync + Clone + 'static,
    T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
    T::Future: Send,
{
    #[instrument(skip_all, err, fields(blob.digest=%digest, instance_name=%self.instance_name))]
    async fn get(&self, digest: &B3Digest) -> Result<Option<BlobMeta>, super::Error> {
        // We cannot easily convert from [proto::BlobMeta] to [BlobMeta] for the empty blob,
        // and it's pointless to look it up anyways.
        if digest == &B3Digest::EMPTY {
            return Ok(Some(BlobMeta::from_digests_and_sizes([])));
        }

        let resp = match self
            .client
            .clone()
            .get_blob(GetBlobRequest::with_digest(*digest))
            .await
        {
            Ok(resp) => resp,
            Err(err) if err.code() == Code::NotFound => return Ok(None),
            Err(err) => Err(Error::Tonic(err))?,
        };

        let GetBlobResponse { blob_meta } = resp.into_inner();
        let proto_blob_meta = blob_meta.ok_or(Error::BlobMetaMissing)?;
        let blob_meta = BlobMeta::try_from(proto_blob_meta).map_err(Error::DecodeBlobMeta)?;

        Ok(Some(blob_meta))
    }

    #[instrument(skip_all, err, fields(blob.digest=%digest, instance_name=%self.instance_name))]
    async fn has(&self, digest: &B3Digest) -> Result<bool, super::Error> {
        // We reply for the empty blob in all cases.
        if digest == &B3Digest::EMPTY {
            return Ok(true);
        }

        match self
            .client
            .clone()
            .stat_blob(StatBlobRequest::with_digest(*digest))
            .await
        {
            Ok(_) => Ok(true),
            Err(err) if err.code() == Code::NotFound => return Ok(false),
            Err(err) => Err(Error::Tonic(err))?,
        }
    }

    #[instrument(skip_all, err, fields(blob.digest=%digest, instance_name=%self.instance_name))]
    async fn put(&self, digest: &B3Digest, blob_meta: BlobMeta) -> Result<(), super::Error> {
        match self
            .client
            .clone()
            .put_blob(PutBlobRequest {
                digest: (*digest).into(),
                blob_meta: Some(blob_meta.into()),
            })
            .await
        {
            Ok(_) => Ok(()),
            Err(err) => Err(Error::Tonic(err))?,
        }
    }

    fn single_chunk_blobs_implicit(&self) -> bool {
        self.single_chunk_blobs_implicit
    }
}

/// Configuration for a [GrpcBlobStore].
#[derive(serde::Deserialize, Debug)]
#[serde(deny_unknown_fields)]
pub struct GRPCBlobStoreConfig {
    url: url::Url,
    /// The remote resolves single-chunk blobs implicitly
    /// (see [BlobStore::single_chunk_blobs_implicit]). In URL form, this is the
    /// `implicit-single-chunk-blobs=1` query parameter.
    #[serde(default)]
    implicit_single_chunk_blobs: bool,
}

/// URL query parameter enabling [GRPCBlobStoreConfig::implicit_single_chunk_blobs].
const IMPLICIT_SINGLE_CHUNK_BLOBS_PARAM: &str = "implicit-single-chunk-blobs";

impl TryFrom<url::Url> for GRPCBlobStoreConfig {
    type Error = Box<dyn std::error::Error + Send + Sync>;
    fn try_from(url: url::Url) -> Result<Self, Self::Error> {
        let mut implicit_single_chunk_blobs = false;
        for (k, v) in url.query_pairs() {
            if k == IMPLICIT_SINGLE_CHUNK_BLOBS_PARAM {
                implicit_single_chunk_blobs = match v.as_ref() {
                    "1" => true,
                    "0" => false,
                    _ => Err(format!(
                        "{IMPLICIT_SINGLE_CHUNK_BLOBS_PARAM} must be 0 or 1"
                    ))?,
                };
            }
        }
        Ok(GRPCBlobStoreConfig {
            url,
            implicit_single_chunk_blobs,
        })
    }
}

#[async_trait]
impl ServiceBuilder for GRPCBlobStoreConfig {
    type Output = dyn BlobStore;
    async fn build<'a>(
        &'a self,
        instance_name: &str,
        _context: &CompositionContext,
    ) -> Result<Arc<Self::Output>, Box<dyn std::error::Error + Send + Sync>> {
        let client = proto::blob_store_service_client::BlobStoreServiceClient::with_interceptor(
            crate::tonic::channel_from_url(&self.url).await?,
            snix_tracing::propagate::tonic::send_trace,
        );
        Ok(Arc::new(
            GrpcBlobStore::from_client(instance_name.to_string(), client)
                .with_single_chunk_blobs_implicit(self.implicit_single_chunk_blobs),
        ))
    }
}

#[derive(thiserror::Error, Debug)]
enum Error {
    #[error(transparent)]
    Tonic(tonic::Status),
    #[error("no blob_meta in GetBlobResponse")]
    BlobMetaMissing,
    #[error("failed to decode BlobMeta")]
    DecodeBlobMeta(#[from] crate::blobstore::blob_meta::DecodeError),
}

impl From<Error> for super::Error {
    fn from(value: Error) -> Self {
        super::Error(Box::new(value))
    }
}

#[cfg(test)]
mod tests {
    use super::GRPCBlobStoreConfig;

    #[test]
    fn implicit_single_chunk_blobs_url_param() {
        let parse = |s: &str| GRPCBlobStoreConfig::try_from(url::Url::parse(s).unwrap());

        assert!(
            !parse("grpc+http://[::1]:8000")
                .unwrap()
                .implicit_single_chunk_blobs
        );
        assert!(
            parse("grpc+http://[::1]:8000?implicit-single-chunk-blobs=1")
                .unwrap()
                .implicit_single_chunk_blobs
        );
        assert!(
            !parse("grpc+http://[::1]:8000?wait-connect=0&implicit-single-chunk-blobs=0")
                .unwrap()
                .implicit_single_chunk_blobs
        );
        assert!(parse("grpc+http://[::1]:8000?implicit-single-chunk-blobs=yes").is_err());
    }
}
