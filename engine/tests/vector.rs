//! Consolidated `vector` integration test suite.

#[cfg(feature = "pgvector")]
#[path = "support/ddl.rs"]
mod ddl;
#[cfg(feature = "pgvector")]
#[path = "support/ddl_error.rs"]
mod ddl_error;
#[cfg(feature = "pgvector")]
#[path = "support/ddl_query.rs"]
mod ddl_query;
#[cfg(feature = "pgvector")]
#[path = "support/hnsw.rs"]
mod hnsw;
#[cfg(feature = "pgvector")]
#[path = "vector/index_ddl_unification.rs"]
mod index_ddl_unification;
#[cfg(feature = "pgvector")]
#[path = "vector/issue09c2b3_edge.rs"]
mod issue09c2b3_edge;
#[cfg(feature = "pgvector")]
#[path = "vector/issue09c2b3_edge2_hnsw.rs"]
mod issue09c2b3_edge2_hnsw;
#[cfg(feature = "pgvector")]
#[path = "support/mapping.rs"]
mod mapping;
#[cfg(feature = "pgvector")]
#[path = "support/outcome.rs"]
mod outcome;
#[cfg(feature = "pgvector")]
#[path = "support/probe_store.rs"]
mod probe_store;
#[cfg(feature = "pgvector")]
#[path = "vector/r11p16_hnsw_marker_sync.rs"]
mod r11p16_hnsw_marker_sync;
#[cfg(feature = "pgvector")]
#[path = "vector/r31p07_hnsw_concurrent_dml.rs"]
mod r31p07_hnsw_concurrent_dml;
#[cfg(feature = "pgvector")]
#[path = "vector/r4c3b2b_hnsw_bind_wiring.rs"]
mod r4c3b2b_hnsw_bind_wiring;
#[cfg(feature = "pgvector")]
#[path = "vector/r4c3b2b_hnsw_flush_wait.rs"]
mod r4c3b2b_hnsw_flush_wait;
#[cfg(feature = "pgvector")]
#[path = "vector/r8p2_vector_key.rs"]
mod r8p2_vector_key;
#[cfg(feature = "pgvector")]
#[path = "vector/r8p6_index_descriptor.rs"]
mod r8p6_index_descriptor;
mod support;
#[cfg(feature = "pgvector")]
#[path = "support/worker.rs"]
mod worker;
