use scale_info::Path;
use shukuzo_core::merkle::Entry;

use crate::StoreError;

/// The number of leading digest bytes in a stored extrinsic hash member.
const HASH_PREFIX_BYTES: usize = 6;

/// One kind of occurrence a lookup region can certify.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Occurrence {
    /// Values in event payloads.
    Events,
    /// Values in reversible storage key parts.
    Keys,
    /// Accounts that signed extrinsics.
    Signers,
    /// Hash prefixes of encoded extrinsics.
    Hashes,
    /// The pallet and variant of a call in an extrinsic.
    Calls,
    /// The pallet and variant of a direct event in a record.
    EventNames,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Floor {
    State,
    Bodies,
}

impl Occurrence {
    pub(crate) const TYPED: [Self; 3] = [Self::Events, Self::Keys, Self::Signers];

    /// The member stored and sought for an extrinsic's Blake2-256 digest.
    pub const fn hash_prefix(
        digest: &[u8; crate::runtime::DIGEST_BYTES],
    ) -> &[u8; HASH_PREFIX_BYTES] {
        digest.first_chunk().expect("a digest has 32 bytes")
    }

    pub(crate) const fn floor(self) -> Floor {
        match self {
            Self::Events | Self::Keys | Self::EventNames => Floor::State,
            Self::Signers | Self::Calls | Self::Hashes => Floor::Bodies,
        }
    }

    pub(crate) fn path(self, logical: &Entry) -> Result<&[String], StoreError> {
        match (self, logical) {
            (Self::Events | Self::Keys | Self::Signers, Entry::Index(path)) => Ok(&path.segments),
            (Self::Hashes | Self::Calls, Entry::Extrinsics)
            | (Self::EventNames, Entry::Main(_)) => Ok(&[]),
            _ => Err(StoreError::UnsupportedEntry),
        }
    }

    /// The physical region for a declared type or a direct source entry.
    pub(crate) fn entry(self, logical: &Entry) -> Result<Entry, StoreError> {
        let path = self.path(logical)?;
        let mut segments = Vec::with_capacity(path.len() + 1);
        segments.push(String::from(self.name()));
        segments.extend(path.iter().cloned());
        Ok(Entry::Index(Path { segments }))
    }

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Events => "events",
            Self::Keys => "keys",
            Self::Signers => "signers",
            Self::Hashes => "hashes",
            Self::Calls => "calls",
            Self::EventNames => "event_names",
        }
    }
}

/// The kind and logical type path of a stored region.
pub(crate) fn decode(entry: &Entry) -> Result<(Occurrence, &[String]), StoreError> {
    let Entry::Index(path) = entry else { return Err(StoreError::UnsupportedEntry) };
    let Some((role, logical)) = path.segments.split_first() else {
        return Err(StoreError::InvalidTag);
    };
    let occurrence = match (role.as_str(), logical) {
        ("events", [_, ..]) => Occurrence::Events,
        ("keys", [_, ..]) => Occurrence::Keys,
        ("signers", [_, ..]) => Occurrence::Signers,
        ("hashes", []) => Occurrence::Hashes,
        ("calls", []) => Occurrence::Calls,
        ("event_names", []) => Occurrence::EventNames,
        _ => return Err(StoreError::InvalidTag),
    };
    Ok((occurrence, logical))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roles_keep_independent_paths() {
        let segments = vec![String::from("events"), String::from("T")];
        let logical = Entry::Index(Path { segments: segments.clone() });
        for occurrence in Occurrence::TYPED {
            let stored = occurrence.entry(&logical).unwrap();
            assert_eq!(decode(&stored).unwrap(), (occurrence, segments.as_slice()));
        }
    }
}
