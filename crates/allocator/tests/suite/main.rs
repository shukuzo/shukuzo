#![cfg(target_os = "linux")]

use std::io::{Read as _, Write as _};
use std::os::unix::net::UnixStream;

use rustix::process::{self, Resource, Rlimit};

#[test]
fn refused_grants_never_start_the_mapping() {
    let maximum = Some(1 << 30);
    process::setrlimit(Resource::Data, Rlimit { current: maximum, maximum }).unwrap();
    let (socket, mut peer) = UnixStream::pair().unwrap();
    shukuzo_allocator::install(socket, 1 << 30).unwrap();
    peer.write_all(&0_u64.to_le_bytes()).unwrap();
    let result: rustix::io::Result<()> =
        shukuzo_allocator::granted(1 << 30, || panic!("mapping without a grant"));
    assert_eq!(result, Err(rustix::io::Errno::NOMEM));
    let mut request = [0; shukuzo_allocator::MESSAGE_BYTES];
    peer.read_exact(&mut request).unwrap();
    let shukuzo_allocator::GrantMessage { op, first: minimum, second: target } =
        shukuzo_allocator::decode_message(&request);
    assert_eq!(op, shukuzo_allocator::OP_UP);
    assert!(minimum > 1 << 30 && target >= minimum);
}
