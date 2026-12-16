use scale_info::Path;
use shukuzo_core::merkle::Entry;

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

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Floor {
    State,
    Bodies,
}

impl Occurrence {
    pub(crate) const ALL: [Self; 3] = [Self::Events, Self::Keys, Self::Signers];

    pub(crate) const fn floor(self) -> Floor {
        match self {
            Self::Events | Self::Keys => Floor::State,
            Self::Signers => Floor::Bodies,
        }
    }

    /// The stored region holding these occurrences of the logical Index entry `logical`.
    pub(crate) fn entry(self, logical: &Entry) -> Result<Entry, StoreError> {
        let Entry::Index(path) = logical else { return Err(StoreError::UnsupportedEntry) };
        let mut segments = Vec::with_capacity(path.segments.len() + 1);
        segments.push(String::from(self.name()));
        segments.extend(path.segments.iter().cloned());
        Ok(Entry::Index(Path { segments }))
    }

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Events => "events",
            Self::Keys => "keys",
            Self::Signers => "signers",
        }
    }
}

/// The kind and logical type path of a stored region.
pub(crate) fn decode(entry: &Entry) -> Result<(Occurrence, &[String]), StoreError> {
    let Entry::Index(path) = entry else { return Err(StoreError::UnsupportedEntry) };
    let Some((role, logical)) = path.segments.split_first() else {
        return Err(StoreError::InvalidTag);
    };
    if logical.is_empty() {
        return Err(StoreError::InvalidTag);
    }
    let occurrence = match role.as_str() {
        "events" => Occurrence::Events,
        "keys" => Occurrence::Keys,
        "signers" => Occurrence::Signers,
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
        for occurrence in Occurrence::ALL {
            let stored = occurrence.entry(&logical).unwrap();
            assert_eq!(decode(&stored).unwrap(), (occurrence, segments.as_slice()));
        }
    }
}
