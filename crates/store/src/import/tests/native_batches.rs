use crate::StoreError;
use crate::file::Row;
use crate::import::{Empty, Keys, batch};
use crate::tests::{bodies, versions};
use arrow::array::{Array as _, AsArray as _};
use shukuzo_core::merkle::Entry;

impl crate::import::Changes {
    /// The latest native version of `key` at or before `block` in this captured file, read
    /// within the reader workspace the caller reserves.
    pub(crate) fn point(
        &self,
        key: &[u8],
        block: u32,
        allowance: usize,
    ) -> Result<Option<Row>, StoreError> {
        let mut pages = self.pin.raw(allowance)?;
        let mut decoding = crate::file::raw::paged::Decoding::default();
        let Some(row) = allowance.checked_sub(pages.row_required()?) else {
            return Err(StoreError::InsufficientMemory);
        };
        let Some(selected) = pages.select(&mut decoding, key, block)? else { return Ok(None) };
        Ok(Some(pages.row(&mut decoding, key, &selected, row)?))
    }
}

#[test]
fn binary_columns_refuse_offset_overflow_before_allocation() {
    let maximum = crate::import::MAX_OFFSET;
    assert_eq!(crate::import::binary_length([maximum - 1, 1].into_iter()).unwrap(), maximum);
    for lengths in [[maximum, 1], [maximum + 1, 0], [usize::MAX, 1]] {
        assert_eq!(
            crate::import::binary_length(lengths.into_iter()).unwrap_err().kind(),
            crate::ErrorKind::Exhausted
        );
    }
}

#[test]
fn typed_rows_strip_exactly_the_native_entry_prefix() {
    let key = vec![1; 33];
    let entry = Entry::Main(Entry::of(&key).into_owned());
    let complete =
        batch(&entry, &versions(&[stored(&key)]), Keys::Complete, Empty::Include).unwrap();
    let typed = batch(&entry, &versions(&[stored(&key)]), Keys::Suffix, Empty::Include).unwrap();
    assert_eq!(complete.column(0).as_binary::<i32>().value(0), key);
    assert_eq!(typed.column(0).as_binary::<i32>().value(0), &[1]);
    assert_eq!(typed.column(3).as_binary::<i32>().value(0), &[7]);
    let mut outside_key = key.clone();
    outside_key[0] = 2;
    let outside = Row::new(&outside_key, 4, stored(&key).payload(), 1024).unwrap();
    assert_eq!(
        batch(&entry, &versions(&[outside]), Keys::Suffix, Empty::Include).unwrap_err().kind(),
        crate::ErrorKind::Source
    );
}

fn stored(key: &[u8]) -> Row {
    Row::new(key, 4, &[1, 1, 0, 0, 0, 7], 1024).unwrap()
}

#[test]
fn empty_body_preserves_its_false_hash_flag() {
    let batch = batch(
        &Entry::Extrinsics,
        &bodies(&[Row::new(&4_u32.to_be_bytes(), 4, &[2, 0], 1024).unwrap()]),
        Keys::Suffix,
        Empty::Include,
    )
    .unwrap();
    assert!(batch.column(0).is_null(0));
    let hashed = batch.column(2).as_boolean();
    assert!(hashed.is_valid(0));
    assert!(!hashed.value(0));
    assert!(batch.column(3).is_null(0));
}

#[test]
fn excluded_empty_body_maps_to_no_rows() {
    let batch = batch(
        &Entry::Extrinsics,
        &bodies(&[Row::new(&4_u32.to_be_bytes(), 4, &[2, 0], 1024).unwrap()]),
        Keys::Suffix,
        Empty::Exclude,
    )
    .unwrap();
    assert_eq!(batch.num_rows(), 0);
}
