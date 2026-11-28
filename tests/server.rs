//! The RESP-like server, driven over a real TCP socket.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;

use strata::{Db, Options};

struct Client {
    r: BufReader<TcpStream>,
    w: TcpStream,
}

impl Client {
    fn send(&mut self, args: &[&[u8]]) {
        let mut req = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            req.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
            req.extend_from_slice(a);
            req.extend_from_slice(b"\r\n");
        }
        self.w.write_all(&req).unwrap();
    }

    fn line(&mut self) -> String {
        let mut l = String::new();
        self.r.read_line(&mut l).unwrap();
        l.trim_end().to_string()
    }

    fn bulk(&mut self) -> Option<Vec<u8>> {
        let h = self.line();
        let n: i64 = h[1..].parse().unwrap();
        if n < 0 {
            return None;
        }
        let mut b = vec![0; n as usize + 2];
        self.r.read_exact(&mut b).unwrap();
        b.truncate(n as usize);
        Some(b)
    }
}

fn start() -> (tempfile::TempDir, Client) {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Db::open(dir.path(), Options::default()).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || strata::server::serve(db, listener));
    let s = TcpStream::connect(addr).unwrap();
    (dir, Client { r: BufReader::new(s.try_clone().unwrap()), w: s })
}

#[test]
fn resp_commands() {
    let (_dir, mut c) = start();
    c.send(&[b"PING"]);
    assert_eq!(c.line(), "+PONG");
    c.send(&[b"SET", b"name", b"strata"]);
    assert_eq!(c.line(), "+OK");
    c.send(&[b"GET", b"name"]);
    assert_eq!(c.bulk(), Some(b"strata".to_vec()));
    c.send(&[b"GET", b"missing"]);
    assert_eq!(c.bulk(), None);
    // Binary-safe values.
    c.send(&[b"SET", b"bin", b"a\r\nb\0c"]);
    assert_eq!(c.line(), "+OK");
    c.send(&[b"GET", b"bin"]);
    assert_eq!(c.bulk(), Some(b"a\r\nb\0c".to_vec()));

    c.send(&[b"MSET", b"k1", b"v1", b"k2", b"v2", b"k3", b"v3"]);
    assert_eq!(c.line(), "+OK");
    c.send(&[b"MGET", b"k1", b"nope", b"k3"]);
    assert_eq!(c.line(), "*3");
    assert_eq!(c.bulk(), Some(b"v1".to_vec()));
    assert_eq!(c.bulk(), None);
    assert_eq!(c.bulk(), Some(b"v3".to_vec()));

    c.send(&[b"RANGE", b"k1", b"k3"]);
    assert_eq!(c.line(), "*4");
    let got: Vec<_> = (0..4).map(|_| c.bulk().unwrap()).collect();
    assert_eq!(got, vec![b"k1".to_vec(), b"v1".to_vec(), b"k2".to_vec(), b"v2".to_vec()]);
    c.send(&[b"RANGE", b"-", b"+", b"LIMIT", b"1"]);
    assert_eq!(c.line(), "*2");
    assert_eq!(c.bulk(), Some(b"bin".to_vec()));
    assert_eq!(c.bulk(), Some(b"a\r\nb\0c".to_vec()));

    c.send(&[b"DEL", b"k1", b"k2", b"nope"]);
    assert_eq!(c.line(), ":2");
    c.send(&[b"FLUSH"]);
    assert_eq!(c.line(), "+OK");
    c.send(&[b"GET", b"k3"]);
    assert_eq!(c.bulk(), Some(b"v3".to_vec()));

    c.send(&[b"GET"]);
    assert!(c.line().starts_with("-ERR wrong number of arguments"));
    c.send(&[b"NOPE"]);
    assert!(c.line().starts_with("-ERR unknown command"));

    // Inline protocol (telnet / nc style).
    c.w.write_all(b"GET name\r\n").unwrap();
    assert_eq!(c.bulk(), Some(b"strata".to_vec()));
    c.send(&[b"STATS"]);
    let stats = String::from_utf8(c.bulk().unwrap()).unwrap();
    assert!(stats.contains("write amplification"), "{stats}");
    c.send(&[b"QUIT"]);
    assert_eq!(c.line(), "+OK");
}

#[test]
fn protocol_errors_close_the_connection_without_crashing_the_server() {
    let (_dir, mut c) = start();
    c.w.write_all(b"*1\r\n$99999999999\r\n").unwrap();
    assert!(c.line().starts_with("-ERR protocol error"));
    let mut rest = String::new();
    assert_eq!(c.r.read_line(&mut rest).unwrap(), 0, "connection should be closed");
}
