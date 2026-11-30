use parity_scale_codec::{Compact, Encode as _};
use scale_info::Path;
use shukuzo_core::merkle::Entry;
use sp_core::H256;

use crate::StoreError;

/// One kind of typed occurrence a lookup region can certify.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Occurrence {
    /// Values in event payloads.
    Events,
    /// Values in reversible storage key parts.
    Keys,
    /// Accounts that signed extrinsics.
    Signers,
}

impl Occurrence {
    pub(crate) const ALL: [Self; 3] = [Self::Events, Self::Keys, Self::Signers];

    const fn name(self) -> &'static str {
        match self {
            Self::Events => "events",
            Self::Keys => "keys",
            Self::Signers => "signers",
        }
    }
}

/// The runtime overrides that selected the declarations of a derived Index region.
#[derive(Debug)]
pub(crate) struct Interpretation(Option<String>);
const DIGEST_BYTES: usize = size_of::<H256>();

impl Interpretation {
    /// The overrides are supplied in ascending spec version order.
    pub(crate) fn new(
        overrides: impl ExactSizeIterator<Item = (u32, [u8; DIGEST_BYTES])>,
    ) -> Result<Self, StoreError> {
        if overrides.len() == 0 {
            return Ok(Self(None));
        }
        let Ok(count) = u32::try_from(overrides.len()) else {
            return Err(StoreError::CountOverflow);
        };
        let mut state = blake2b_simd::Params::new().hash_length(DIGEST_BYTES).to_state();
        let _ = state.update(&Compact(count).encode());
        for (version, code) in overrides {
            let _ = state.update(&version.to_le_bytes());
            let _ = state.update(&code);
        }
        let digest = H256::from_slice(state.finalize().as_bytes());
        Ok(Self(Some(format!("{digest:x}"))))
    }

    /// The digest naming this particular selection of overrides.
    pub(crate) fn digest(&self) -> Option<[u8; DIGEST_BYTES]> {
        let text = self.0.as_deref()?;
        let mut bytes = [0; DIGEST_BYTES];
        hex::decode_to_slice(text, &mut bytes).expect("Interpretation encodes a full hex digest");
        Some(bytes)
    }

    pub(crate) fn entry(
        &self,
        occurrence: Occurrence,
        logical: &Entry,
    ) -> Result<Entry, StoreError> {
        let Entry::Index(path) = logical else { return Err(StoreError::UnsupportedEntry) };
        let mut segments = Vec::with_capacity(path.segments.len() + 1);
        let role = occurrence.name();
        segments.push(match &self.0 {
            Some(digest) => format!("{role}@{digest}"),
            None => String::from(role),
        });
        segments.extend(path.segments.iter().cloned());
        Ok(Entry::Index(Path { segments }))
    }

    pub(crate) fn accepts(&self, entry: &Entry) -> Result<bool, StoreError> {
        let (_, _, overrides) = decode(entry)?;
        Ok(overrides == self.0.as_deref())
    }
}

/// The kind, logical type path and optional override binding of a stored region.
pub(crate) fn decode(entry: &Entry) -> Result<(Occurrence, &[String], Option<&str>), StoreError> {
    let Entry::Index(path) = entry else { return Err(StoreError::UnsupportedEntry) };
    let Some((segment, logical)) = path.segments.split_first() else {
        return Err(StoreError::InvalidTag);
    };
    if logical.is_empty() {
        return Err(StoreError::InvalidTag);
    }
    let (role, overrides) = match segment.split_once('@') {
        Some((role, digest))
            if digest.len() == DIGEST_BYTES * 2
                && digest.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')) =>
        {
            (role, Some(digest))
        }
        Some(_) => return Err(StoreError::InvalidTag),
        None => (segment.as_str(), None),
    };
    let occurrence = match role {
        "events" => Occurrence::Events,
        "keys" => Occurrence::Keys,
        "signers" => Occurrence::Signers,
        _ => return Err(StoreError::InvalidTag),
    };
    Ok((occurrence, logical, overrides))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roles_and_override_interpretations_keep_independent_paths() {
        let logical = Entry::Index(Path { segments: vec!["events".into(), "T".into()] });
        let overrides = [(7_u32, [3_u8; DIGEST_BYTES]), (19, [5; DIGEST_BYTES])];
        let default = Interpretation::new(core::iter::empty()).unwrap();
        let selected = Interpretation::new(overrides.into_iter()).unwrap();
        let expected = format!(
            "{:x}",
            H256::from(sp_crypto_hashing::blake2_256(&overrides.as_slice().encode()))
        );
        for occurrence in Occurrence::ALL {
            let normal = default.entry(occurrence, &logical).unwrap();
            let bound = selected.entry(occurrence, &logical).unwrap();
            let (role, path, binding) = decode(&normal).unwrap();
            let (other_role, other_path, other_binding) = decode(&bound).unwrap();
            assert_eq!(role, occurrence);
            assert_eq!(path, ["events", "T"]);
            assert_eq!(binding, None);
            assert_eq!(other_role, role);
            assert_eq!(other_path, path);
            assert_eq!(other_binding, Some(expected.as_str()));
            assert!(default.accepts(&normal).unwrap());
            assert!(selected.accepts(&bound).unwrap());
            assert!(!default.accepts(&bound).unwrap());
            assert!(!selected.accepts(&normal).unwrap());
        }
    }
}
