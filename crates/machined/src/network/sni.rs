//! Reading the server name from a TLS ClientHello, and matching it against an `allow` policy.

/// The most of a ClientHello the proxy reads before giving up.
pub const MAX_HELLO: usize = 16 << 10;

#[derive(Debug, PartialEq, Eq)]
pub enum Sni {
    /// The bytes so far don't hold a whole ClientHello record yet.
    Incomplete,
    Name(String),
    /// Not TLS, no SNI, or malformed.
    Invalid,
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.0.len() < n {
            return None;
        }
        let (head, rest) = self.0.split_at(n);
        self.0 = rest;
        Some(head)
    }

    fn u8(&mut self) -> Option<usize> {
        self.take(1).map(|b| usize::from(b[0]))
    }

    fn u16(&mut self) -> Option<usize> {
        self.take(2)
            .map(|b| usize::from(u16::from_be_bytes([b[0], b[1]])))
    }

    fn vec8(&mut self) -> Option<&'a [u8]> {
        let n = self.u8()?;
        self.take(n)
    }

    fn vec16(&mut self) -> Option<&'a [u8]> {
        let n = self.u16()?;
        self.take(n)
    }
}

/// The SNI host name of the ClientHello at the start of `bytes` (the first TLS record).
pub fn parse(bytes: &[u8]) -> Sni {
    let mut record = Reader(bytes);
    let Some(header) = record.take(5) else {
        return Sni::Incomplete;
    };
    if header[0] != 22 || header[1] != 3 {
        return Sni::Invalid; // Not a TLS handshake record.
    }
    let len = usize::from(u16::from_be_bytes([header[3], header[4]]));
    let Some(body) = record.take(len) else {
        return if 5 + len > MAX_HELLO {
            Sni::Invalid
        } else {
            Sni::Incomplete
        };
    };
    client_hello(body).map_or(Sni::Invalid, Sni::Name)
}

fn client_hello(body: &[u8]) -> Option<String> {
    let mut r = Reader(body);
    if r.u8()? != 1 {
        return None; // Not a ClientHello.
    }
    let len = (r.u8()? << 16) | r.u16()?;
    let mut hello = Reader(r.take(len)?);
    hello.take(2 + 32)?; // Version and random.
    hello.vec8()?; // Session id.
    hello.vec16()?; // Cipher suites.
    hello.vec8()?; // Compression methods.
    let mut extensions = Reader(hello.vec16()?);
    while !extensions.0.is_empty() {
        let kind = extensions.u16()?;
        let data = extensions.vec16()?;
        if kind != 0 {
            continue;
        }
        let mut list = Reader(Reader(data).vec16()?);
        while !list.0.is_empty() {
            let name_type = list.u8()?;
            let name = list.vec16()?;
            if name_type == 0 {
                let name = std::str::from_utf8(name).ok()?.to_ascii_lowercase();
                let ok = !name.is_empty()
                    && name.len() <= 253
                    && name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.');
                return ok.then_some(name);
            }
        }
        return None;
    }
    None
}

/// Whether `name` is allowed: an exact match, or `*.example.com` for one or more labels under
/// `example.com` (never `example.com` itself).
pub fn allowed(name: &str, domains: &[String]) -> bool {
    let name = name.trim_end_matches('.');
    domains.iter().any(|d| {
        let d = d.trim_end_matches('.').to_ascii_lowercase();
        match d.strip_prefix("*.") {
            Some(base) => name
                .strip_suffix(base)
                .and_then(|head| head.strip_suffix('.'))
                .is_some_and(|head| !head.is_empty()),
            None => name == d,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A minimal ClientHello carrying `name` in its SNI extension.
    fn hello(name: &str) -> Vec<u8> {
        let mut sni = Vec::new();
        sni.extend_from_slice(&((name.len() + 3) as u16).to_be_bytes());
        sni.push(0);
        sni.extend_from_slice(&(name.len() as u16).to_be_bytes());
        sni.extend_from_slice(name.as_bytes());
        let mut ext = vec![0, 0];
        ext.extend_from_slice(&(sni.len() as u16).to_be_bytes());
        ext.extend_from_slice(&sni);
        let mut body = vec![3, 3];
        body.extend_from_slice(&[7; 32]);
        body.push(0); // Session id.
        body.extend_from_slice(&[0, 2, 0x13, 0x01]); // One cipher suite.
        body.extend_from_slice(&[1, 0]); // Null compression.
        body.extend_from_slice(&(ext.len() as u16).to_be_bytes());
        body.extend_from_slice(&ext);
        let mut handshake = vec![1, 0];
        handshake.extend_from_slice(&(body.len() as u16).to_be_bytes());
        handshake.extend_from_slice(&body);
        let mut record = vec![22, 3, 1];
        record.extend_from_slice(&(handshake.len() as u16).to_be_bytes());
        record.extend_from_slice(&handshake);
        record
    }

    #[test]
    fn sni_is_read_and_matched() {
        let bytes = hello("API.Anthropic.com");
        assert_eq!(parse(&bytes), Sni::Name("api.anthropic.com".into()));
        assert_eq!(parse(&bytes[..bytes.len() - 1]), Sni::Incomplete);
        assert_eq!(parse(b"GET / HTTP/1.1\r\n"), Sni::Invalid);

        let domains = ["api.anthropic.com".to_string(), "*.github.com".to_string()];
        assert!(allowed("api.anthropic.com", &domains));
        assert!(allowed("codeload.github.com", &domains));
        assert!(allowed("a.b.github.com", &domains));
        assert!(!allowed("github.com", &domains));
        assert!(!allowed("evilgithub.com", &domains));
        assert!(!allowed("anthropic.com", &domains));
    }
}
