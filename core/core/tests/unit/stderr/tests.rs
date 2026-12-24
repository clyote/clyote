use super::*;

struct Refuses(std::io::ErrorKind);

impl Write for Refuses {
    fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
        Err(self.0.into())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn a_text_nobody_can_read_is_dropped() {
    write_to(
        &mut Refuses(std::io::ErrorKind::BrokenPipe),
        "line\n".to_owned(),
    );
    write_to(
        &mut Refuses(std::io::ErrorKind::StorageFull),
        "line\n".to_owned(),
    );
    let mut written = Vec::new();
    write_to(&mut written, "line\n".to_owned());
    assert_eq!(written, b"line\n");
}
