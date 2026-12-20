use atto_wire::{Frame, Kind};
use std::io::{self, ErrorKind, Read, Write};
/// Both streams must be authenticated and authorized before calling.
/// Discard both on error. Ambiguous writes must not be silently redelivered.
pub fn relay_one(
    down: &mut (impl Read + Write),
    up: &mut (impl Read + Write),
    actor: u64,
    sender: u64,
) -> io::Result<()> {
    let mut request = Frame::read(&mut *down)?;
    if request.kind != Kind::Send || request.actor != actor || request.sender != sender {
        return Err(ErrorKind::PermissionDenied.into());
    }
    request.write(&mut *up)?;
    let response = Frame::read(&mut *up)?;
    request.payload.clear();
    request.kind = response.kind;
    if response.kind == Kind::Send || response != request {
        return Err(ErrorKind::InvalidData.into());
    }
    response.write(down)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[derive(Default)]
    struct Duplex(std::io::Cursor<Vec<u8>>, Vec<u8>);
    impl Read for Duplex {
        fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
            self.0.read(b)
        }
    }
    impl Write for Duplex {
        fn write(&mut self, b: &[u8]) -> io::Result<usize> {
            self.1.write(b)
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    #[test]
    fn relay_or_fail_closed() {
        for (sender, corr) in [(2, 3), (2, 4), (9, 3)] {
            let mut down = Duplex::default();
            let mut up = Duplex::default();
            let mut f = Frame {
                kind: Kind::Send,
                schema: 1,
                sender,
                actor: 1,
                correlation: 3,
                incarnation: 1,
                epoch: 1,
                payload: vec![42],
            };
            f.write(down.0.get_mut()).unwrap();
            f.kind = Kind::Full;
            f.correlation = corr;
            f.payload.clear();
            f.write(up.0.get_mut()).unwrap();
            let ok = relay_one(&mut down, &mut up, 1, 2).is_ok();
            assert_eq!(ok, sender == 2 && corr == 3);
            assert_eq!(up.1.is_empty(), sender != 2);
            if ok {
                assert_eq!(Frame::read(&down.1[..]).unwrap(), f)
            } else {
                assert!(down.1.is_empty())
            }
        }
    }
}
