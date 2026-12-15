//! Decoding a storage value by its runtime metadata type through its compiled program, and
//! encoding it back, and scanning its records for account ids as an account index derives its
//! rows: the `System.Events` value the first block of the committed Finney slice writes, typed by
//! Finney's metadata.

use core::ops::ControlFlow;
use std::collections::BTreeMap;
use std::sync::Arc;

use frame_decode::storage::StorageTypeInfo as _;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _};
use scale_info::TypeDef;
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::declaration::Tree;

use crate::columns::Declared;

/// One block's changes by trie, as the slice records them.
type Changes = BTreeMap<Option<Vec<u8>>, Vec<(Vec<u8>, Option<Vec<u8>>)>>;

pub(crate) fn run() {
    let encoded = shukuzo_test_utils::vectors::protected("shapes/finney/metadata.scale");
    let metadata = Arc::new(RuntimeMetadataPrefixed::decode_all(&mut encoded.as_slice()).unwrap());
    let RuntimeMetadata::V16(native) = &metadata.1 else { panic!("Finney's metadata is V16") };
    let info = native.storage_info("System", "Events").unwrap();
    let id = info.value_id;
    let declared = Declared::from_metadata(Arc::clone(&metadata), id);
    let changes = zstd::decode_all(
        shukuzo_test_utils::vectors::protected("slice/changes.scale.zst").as_slice(),
    )
    .unwrap();
    let changes = Vec::<Changes>::decode_all(&mut changes.as_slice()).unwrap();
    let key = frame_decode::storage::encode_storage_key_prefix("System", "Events");
    let (_, events) = changes[0][&None].iter().find(|(changed, _)| *changed == key).unwrap();
    let events = events.as_deref().unwrap();

    let program = declared.program();
    let decode = || {
        let mut charge = Charge::default();
        let (decoder, rest) =
            program.decoder(1, &mut charge).unwrap().append(events, &mut charge).unwrap();
        assert_eq!(rest, <&[u8]>::default());
        decoder.finish(&mut charge).unwrap()
    };
    shukuzo_test_utils::bench::bench("decode System.Events", 2_000, decode);
    let column = decode();
    shukuzo_test_utils::bench::bench("encode System.Events", 2_000, || {
        declared.encode(column.value().as_ref(), 0)
    });

    let TypeDef::Sequence(sequence) = &native.types.resolve(id).unwrap().type_def else {
        panic!("System.Events is a sequence")
    };
    let records = Declared::from_metadata(Arc::clone(&metadata), sequence.type_param.id);
    let scanner = Program::reporting(
        &records.binding(),
        &crate::columns::scan_selection(),
        |site| Ok(matches!(site.tree, Tree::Account).then_some(0)),
        &mut Charge::default(),
    )
    .unwrap();
    shukuzo_test_utils::bench::bench("scan System.Events for account ids", 2_000, || {
        let mut input = events;
        let count = Compact::<u32>::decode(&mut input).unwrap().0;
        let mut found = 0;
        let _ = scanner
            .scan::<(), _>(&mut input, count, &mut Charge::default(), |_, _, values| {
                found += values.len();
                ControlFlow::Continue(())
            })
            .unwrap();
        assert_eq!(input, <&[u8]>::default());
        found
    });
}
