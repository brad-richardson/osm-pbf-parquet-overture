pub type OsmPbfParquetResult<T> = Result<T, OsmPbfParquetError>;

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum OsmPbfParquetError {
    // External errors (foreign errors)
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Arrow(#[from] arrow_schema::ArrowError),
    #[error(transparent)]
    Parquet(#[from] parquet::errors::ParquetError),
    #[error(transparent)]
    ObjectStore(#[from] object_store::Error),
    #[error(transparent)]
    ObjectStorePath(#[from] object_store::path::Error),
    #[error(transparent)]
    TokioJoin(#[from] tokio::task::JoinError),
    #[error(transparent)]
    SemaphoreAcquire(#[from] tokio::sync::AcquireError),
    #[error(transparent)]
    CpuExecutor(#[from] crate::cpu_executor::CpuExecutorError),

    // Domain errors
    #[error("unknown blob type: {0}")]
    UnknownBlobType(String),
    #[error("blob decode error: {0}")]
    BlobDecode(String),
    #[error("writer already closed")]
    WriterClosed,
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    // Geometry subsystem errors. These keep their own type so a caller can
    // tell a full disk or a corrupt index from a bad CLI argument, and so the
    // source chain survives to the top level.
    #[error("node location index: {0}")]
    NodeLocation(#[from] crate::node_location::NodeLocationError),
    #[error("relation-way store: {0}")]
    RelationWayStore(#[from] crate::relation_way_store::RelationWayStoreError),
    #[error("relation topology: {0}")]
    RelationTopology(#[from] crate::relation_topology::RelationTopologyError),
    #[error("relation polygon topology: {0}")]
    RelationPolygonTopology(
        #[from] crate::relation_topology_i_overlay::IOverlayRelationTopologyError,
    ),
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use super::OsmPbfParquetError;
    use crate::node_location::NodeLocationError;
    use crate::relation_way_store::RelationWayStoreError;

    #[test]
    fn geometry_subsystem_failures_keep_their_kind_and_source() {
        // These used to arrive as InvalidArgument(String), which made a full
        // scratch disk indistinguishable from a bad CLI flag and dropped the
        // source chain entirely.
        let exhausted: OsmPbfParquetError = RelationWayStoreError::ScratchLimitExceeded {
            limit_bytes: 1 << 30,
            required_bytes: 1 << 31,
        }
        .into();
        assert!(
            matches!(exhausted, OsmPbfParquetError::RelationWayStore(_)),
            "scratch exhaustion should not be an argument error"
        );
        assert!(exhausted.source().is_some(), "source chain was dropped");
        assert!(!exhausted.to_string().starts_with("invalid argument"));

        let frozen: OsmPbfParquetError = NodeLocationError::StoreFrozen.into();
        assert!(matches!(frozen, OsmPbfParquetError::NodeLocation(_)));
        assert!(frozen.source().is_some());
    }
}
