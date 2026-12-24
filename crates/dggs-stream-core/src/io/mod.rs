//! Byte-level input shared by every reader: local paths and remote objects alike.
//!
//! Nothing here knows about a file format. [`http_range`](crate::io::http_range) reads byte ranges of remote
//! objects (HTTP, HTTPS and S3 URLs) with retries, consistency checks and a block cache;
//! format readers (GeoTIFF today) and other remote inputs (NTv2 grid files, output
//! staging) build on it. [`output`](crate::io::output) writes local files that appear once complete.

pub mod http_range;
pub mod output;

pub use http_range::{
    is_remote_url, normalize_url, ByteCache, HttpRangeReader, HttpTransport, ProbeResult,
    RemoteHttpSource,
};

#[cfg(test)]
mod tests {
    /// The client lived at `raster::http_range` before; that path, and the `raster::`
    /// re-exports, stay for crates that still use them.
    #[test]
    fn the_former_raster_paths_still_resolve() {
        use crate::raster::http_range::{RemoteSourceFactory, DEFAULT_BLOCK_SIZE};
        use crate::raster::{is_remote_url, RemoteHttpSource};
        assert_eq!(DEFAULT_BLOCK_SIZE, 131_072);
        assert!(is_remote_url("https://example.com/a.tif"));
        let _: Option<RemoteSourceFactory> = None;
        let _: Option<RemoteHttpSource> = None;
    }
}
