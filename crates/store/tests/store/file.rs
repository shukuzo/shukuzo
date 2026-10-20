use parity_scale_codec::{DecodeAll as _, Encode as _};
use shukuzo_core::merkle::Entry;
use shukuzo_store::{File, file};
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use std::fs::OpenOptions;
use std::io;
use std::io::{Cursor, Read};

#[test]
fn file_identity_matches_blake2b() {
    let mut reader = Cursor::new(b"prefixabc");
    reader.set_position(6);
    let actual = File::import(&mut reader).unwrap();
    let hash = H256::from_slice(
        &hex::decode("bddd813c634239723171ef3fee98579b94964e3bb1cb3e427262c8c068d52319").unwrap(),
    );
    let claim = File::decode_all(&mut (hash, 3_u64).encode().as_slice()).unwrap();
    assert_eq!(actual, claim);
    assert_eq!(reader.position(), 9);
    assert_eq!(actual.hash(), hash);
    assert_eq!(actual.bytes(), 3);
    assert_eq!(actual.name(), hex::encode(hash));
    for encoded in [(H256::zero(), 3_u64).encode(), (hash, 4_u64).encode()] {
        let claim = File::decode_all(&mut encoded.as_slice()).unwrap();
        assert_ne!(actual, claim);
    }
    let empty = File::import(&mut io::empty()).unwrap();
    assert_eq!(empty.name(), "0e5751c026e543b2e8ab2eb06099daa1d1e5df47778f7787faab45cdf12fe3a8");
    assert_eq!(empty.bytes(), 0);
    let data = vec![0x52; 2 * 64 * 1024 + 5];
    let claim =
        File::decode_all(&mut (BlakeTwo256::hash(&data), data.len() as u64).encode().as_slice())
            .unwrap();
    assert_eq!(File::import(&mut data.as_slice()).unwrap(), claim);
}

struct Interrupted {
    reader: Cursor<&'static [u8]>,
    calls: usize,
}

impl Read for Interrupted {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.calls += 1;
        if self.calls == 1 {
            return Err(io::ErrorKind::Interrupted.into());
        }
        self.reader.read(buf)
    }
}

#[test]
fn file_reader_preserves_io_contract() {
    let mut reader = Interrupted { reader: Cursor::new(b"abc"), calls: 0 };
    assert_eq!(File::import(&mut reader).unwrap(), File::import(&mut b"abc".as_slice()).unwrap());
    assert_eq!(reader.reader.position(), 3);
    assert!(reader.calls > 1);
    let directory = shukuzo_test_utils::directory::scratch();
    let mut reader = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(directory.path().join("write-only"))
        .unwrap();
    let expected = reader.read(&mut [0]).unwrap_err();
    let actual = File::import(&mut reader).unwrap_err();
    assert_eq!(actual.kind(), expected.kind());
    assert_eq!(actual.raw_os_error(), expected.raw_os_error());
}

#[test]
fn file_kind_carries_its_entry() {
    for (index, kind) in [
        file::Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(b"key").into_owned()))),
        file::Kind::Storage(file::Storage::Snapshot(Entry::Main(Entry::of(b"key").into_owned()))),
        file::Kind::Chain(file::Chain::Merkle),
        file::Kind::Chain(file::Chain::Block),
    ]
    .into_iter()
    .enumerate()
    {
        let bytes = kind.encode();
        assert_eq!(bytes[0], index as u8);
        assert_eq!(file::Kind::decode_all(&mut bytes.as_slice()).unwrap(), kind);
    }
    assert_eq!(
        file::Kind::decode_all(&mut [255].as_slice()).unwrap_err().to_string(),
        "invalid Kind variant"
    );
}
