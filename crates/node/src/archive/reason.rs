//! Why a source that is no full archive this node reads is refused.

pub(crate) const CHAIN: &str = "archive genesis differs from the selected chain";
pub(crate) const CHANGED: &str = "archive source changed while it was copied";
pub(crate) const COLUMNS: &str = "archive source requires the SDK's thirteen columns";
pub(crate) const DIRECTORY: &str =
    "archive secondary directory must be empty and outside the source";
pub(crate) const EXCLUSION: &str = "source must allow writer exclusion (a `lock` file on a \
                                    filesystem with locks) or be copied to a local filesystem \
                                    first";
pub(crate) const HEADER: &str = "archive header number or hash differs from its lookup key";
pub(crate) const IDENTITY: &str = "archive backend markers are missing or ambiguous";
pub(crate) const INDEX: &str = "archive index file has an invalid identity or length";
pub(crate) const JOURNAL: &str =
    "archive journal has an invalid block, node key or conflicting node content";
pub(crate) const KEY: &str = "archive lookup key must contain a four-byte number and 32-byte hash";
pub(crate) const METADATA: &str =
    "archive metadata does not match the pinned full database profile";
pub(crate) const PRUNING: &str = "archive state pruning must be archive or archive_canonical";
pub(crate) const RECOVERY: &str = "archive source requires a clean shutdown before reading";
pub(crate) const TABLE: &str = "archive value table has an invalid identity";
pub(crate) const VERSION: &str = "unsupported SDK archive database version";
