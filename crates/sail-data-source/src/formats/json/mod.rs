// SPDX-License-Identifier: Apache-2.0

use datafusion::catalog::Session;
use datafusion_common::{DataFusionError, Result};
use sail_common_datafusion::datasource::OptionLayer;

use crate::listing::source::{FormatFactory, ListingDataSource};
use crate::options::ResolveOptions;
use crate::options::r#gen::{JsonReadOptions, JsonWriteOptions};

// Some of the code in the `read` and `write` modules is adapted from the DataFusion `JsonFormat` implementation.

mod options;
mod read;
pub mod source;
pub mod write;

pub use read::JsonReadFormat;
pub use source::JsonSource;
pub use write::{JsonWriteFormat, SparkJsonSink};

pub type JsonDataSource = ListingDataSource<JsonFormatFactory>;

#[derive(Debug, Default)]
pub struct JsonFormatFactory;

impl FormatFactory for JsonFormatFactory {
    type Read = JsonReadFormat;
    type Write = JsonWriteFormat;

    fn name() -> &'static str {
        "json"
    }

    fn read(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Read> {
        let options = JsonReadOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        options.temporal_options().validate_time_zone()?;
        Ok(JsonReadFormat { options })
    }

    fn write(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Write> {
        let options = JsonWriteOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        options.temporal_options().validate_time_zone()?;
        Ok(JsonWriteFormat { options })
    }
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/datasource-json/src/mod.rs
#[expect(clippy::unwrap_used)]
#[cfg(test)]
pub(crate) mod test_utils {
    use std::sync::Arc;

    use bytes::Bytes;
    use object_store::chunked::ChunkedStore;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

    /// Chunk sizes exercised by every parameterised test.
    ///
    /// `usize::MAX` is intentionally included: `ChunkedStore` treats it as
    /// "one chunk containing everything", giving the single-chunk fast path.
    pub const CHUNK_SIZES: &[usize] = &[1, 2, 3, 4, 5, 7, 8, 11, 13, 16, usize::MAX];

    /// Seed a fresh `InMemory` store with `data` and wrap it in a
    /// [`ChunkedStore`] that splits every GET response into `chunk_size`-byte
    /// pieces.
    pub async fn make_chunked_store(
        data: &[u8],
        chunk_size: usize,
    ) -> (Arc<dyn ObjectStore>, Path) {
        let inner = Arc::new(InMemory::new());
        let path = Path::from("test");
        inner
            .put(&path, PutPayload::from(Bytes::copy_from_slice(data)))
            .await
            .unwrap();
        (Arc::new(ChunkedStore::new(inner, chunk_size)), path)
    }
}
// SPDX-SnippetEnd
