use serde_json::json;
use sp_core::storage::StorageKey;

use crate::{calls, network, sparse};

pub(crate) fn run() {
    calls::run(network::Fixture { value: sparse::value, ..Default::default() }, |calls| {
        let mut inputs = vec![("0 keys".to_owned(), Vec::new())];
        for count in [1, 16, 256] {
            inputs.push((
                format!("{count} absent keys"),
                (network::KEYS..network::KEYS + count).rev().collect(),
            ));
            inputs.push((
                format!("{count} copies of the changing key"),
                vec![network::KEYS - 1; count as usize],
            ));
            inputs.push((
                format!("{count} mixed and repeated keys"),
                (0..count)
                    .rev()
                    .map(|offset| match offset % 4 {
                        0 | 3 => network::KEYS - 1,
                        1 => network::KEYS + offset,
                        _ => offset / 4,
                    })
                    .collect(),
            ));
        }
        for (place, number) in
            network::places().into_iter().filter(|(_, number)| *number >= network::FIRST)
        {
            let spans: Vec<_> = [1, 16, 128, network::LAST - network::FIRST + 1]
                .into_iter()
                .filter(|span| *span <= number - network::FIRST + 1)
                .collect();
            for span in spans {
                let first = number + 1 - span;
                let from = calls.headers[first as usize].hash();
                let to = calls.headers[number as usize].hash();
                for (shape, indices) in &inputs {
                    let keys: Vec<_> =
                        indices.iter().map(|index| StorageKey(network::key(*index))).collect();
                    let shape = format!("for {shape} over {span} blocks {place}");
                    let iterations = (256 / (span * keys.len().max(1) as u32)).clamp(2, 20);
                    calls::parameters(
                        &calls,
                        &["state_queryStorage"],
                        &shape,
                        &[("keys", json!(&keys)), ("block", json!(from)), ("hash", json!(to))],
                        iterations,
                    );
                }
            }
        }
    });
}
