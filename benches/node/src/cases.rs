//! Request input series shared by storage and proof subjects.
use crate::network;

pub(crate) fn indices(count: u32, order: &str) -> Vec<(String, Vec<u32>)> {
    let mut inputs = Vec::new();
    let present: Vec<_> = (network::KEYS - count..network::KEYS).rev().collect();
    inputs.push((format!("{count} {order} keys"), present.clone()));
    if count > 1 {
        inputs.push((
            format!("{count} present and absent keys"),
            present
                .iter()
                .enumerate()
                .map(
                    |(offset, index)| {
                        if offset % 2 == 0 { *index } else { network::KEYS + offset as u32 }
                    },
                )
                .collect(),
        ));
        inputs.push((
            format!("{count} repeated keys"),
            present.iter().step_by(2).flat_map(|index| [*index; 2]).collect(),
        ));
    }
    inputs
}
