//! The store's value read, as `state_getStorage` reads one value at a block, at each place of the
//! store `places` builds: keys of the first state that blocks rewrite, whose versions each place
//! holds where its state does, and keys no block writes, whose version is the first state's. Each
//! key is read once at its block, after the block beside it read it, so a line finds the database
//! and file pages warm and its own block's values unread. At the head and in the newest closed
//! range also the same key again, keys no state holds, removed keys, the runtime's code, and 16
//! and 256 keys per call; and the bare database get of the same keys from a table holding the
//! first state's rows.

use redb::ReadableDatabase as _;
use shukuzo_store::Store;

use crate::generated;
use crate::places::{self, Place};

/// The keys a line reads one per call at its block.
const KEYS: usize = 400;

/// Reads `keys` at `place`, `per_call` keys a call, each once, after the block beside it read
/// them.
fn values(store: &Store, line: &str, place: &Place, keys: &[&[u8]], per_call: usize) {
    for key in keys {
        let _ = store.value(&place.beside, key).unwrap();
    }
    let mut calls = keys.chunks_exact(per_call);
    let iterations = u32::try_from(keys.len() / per_call - 1).unwrap();
    shukuzo_test_utils::bench::bench(&format!("{line} {}", place.name), iterations, || {
        for key in calls.next().unwrap() {
            let _ = core::hint::black_box(store.value(&place.hash, key).unwrap());
        }
    });
}

pub(crate) fn run() {
    let places = places::places();
    let store = &places.slice.store;
    let written = places.written();
    let unwritten = places.unwritten();
    let absent = places.absent();
    let absent: Vec<&[u8]> = absent.iter().map(Vec::as_slice).collect();
    let removed = places.removed();
    for place in &places.places {
        values(store, "value of written keys", place, &written[..KEYS], 1);
        values(store, "value of unwritten keys", place, &unwritten[..KEYS], 1);
    }
    let (sixteen, many) = written[KEYS..].split_at(16 * 25);
    for place in ["at the head", "in the newest closed range"].map(|name| places.place(name)) {
        shukuzo_test_utils::bench::bench(
            &format!("value of one key again {}", place.name),
            20_000,
            || store.value(&place.hash, written[0]).unwrap(),
        );
        values(store, "value of absent keys", place, &absent[..KEYS], 1);
        values(store, "value of removed keys", place, &removed, 1);
        shukuzo_test_utils::bench::bench(&format!("value of the code {}", place.name), 200, || {
            store.value(&place.hash, sp_storage::well_known_keys::CODE).unwrap()
        });
        values(store, "values of 16 written keys", place, sixteen, 16);
        values(store, "values of 256 written keys", place, &many[..256 * 6], 256);
    }

    // The state database's share of the store's cache.
    let directory = shukuzo_test_utils::directory::scratch();
    let mut builder = redb::Database::builder();
    let _ = builder.set_cache_size(generated::DATABASE_CACHE_BYTES);
    let database = builder.create(directory.path().join("state.redb")).unwrap();
    let table = redb::TableDefinition::<&[u8], &[u8]>::new("state");
    let write = database.begin_write().unwrap();
    {
        let mut rows = write.open_table(table).unwrap();
        for (key, value) in &places.deep.state[&None] {
            let _ = rows.insert(key.as_slice(), value.as_slice()).unwrap();
        }
    }
    write.commit().unwrap();
    let read = database.begin_read().unwrap();
    let rows = read.open_table(table).unwrap();
    for key in &written[..KEYS] {
        let _ = rows.get(*key).unwrap();
    }
    let mut keys = written[..KEYS].iter();
    shukuzo_test_utils::bench::bench(
        "database get of written keys",
        u32::try_from(KEYS - 1).unwrap(),
        || {
            let value = rows.get(*keys.next().unwrap()).unwrap();
            value.map(|value| value.value().to_vec())
        },
    );
}
