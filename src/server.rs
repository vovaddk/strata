//! A tiny RESP2-compatible TCP server for demos.
//!
//! Requests are either RESP arrays of bulk strings (what `redis-cli` sends) or inline commands
//! (`GET key\r\n`, handy with `nc`/telnet). Supported commands:
//!
//! | command | reply |
//! |---|---|
//! | `PING [msg]` | `+PONG` or the message |
//! | `GET key` | bulk string or null |
//! | `SET key value` | `+OK` |
//! | `DEL key [key ...]` | number of keys that existed |
//! | `MSET k v [k v ...]` | `+OK`, applied as one atomic batch |
//! | `MGET key [key ...]` | array of bulk strings / nulls |
//! | `RANGE start end [LIMIT n]` | flat array `k1 v1 k2 v2 ...` for keys in `[start, end)`; `-` / `+` mean unbounded |
//! | `FLUSH` | `+OK` after the memtable is on disk |
//! | `STATS` / `INFO` | bulk string with engine counters |
//! | `COMMAND ...` | empty array (keeps `redis-cli` happy) |
//! | `QUIT` | `+OK`, then the connection closes |

use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::ops::Bound;
use std::sync::Arc;

use crate::{Db, WriteBatch};

const MAX_BULK: usize = 64 << 20;
const MAX_ARGS: usize = 1 << 20;
const DEFAULT_RANGE_LIMIT: usize = 1000;

/// Accepts connections forever, one thread per client.
pub fn serve(db: Arc<Db>, listener: TcpListener) -> io::Result<()> {
    for stream in listener.incoming() {
        let stream = stream?;
        let db = db.clone();
        std::thread::spawn(move || {
            let _ = handle_client(&db, stream);
        });
    }
    Ok(())
}

/// Serves one connection until the client disconnects or sends `QUIT`.
pub fn handle_client(db: &Db, stream: TcpStream) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut out = BufWriter::new(stream);
    loop {
        let args = match read_command(&mut reader) {
            Ok(Some(a)) => a,
            Ok(None) => return Ok(()),
            Err(e) if e.kind() == io::ErrorKind::InvalidData => {
                write_error(&mut out, &format!("protocol error: {e}"))?;
                out.flush()?;
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        if args.is_empty() {
            continue;
        }
        let quit = args[0].eq_ignore_ascii_case(b"QUIT");
        execute(db, &args, &mut out)?;
        out.flush()?;
        if quit {
            return Ok(());
        }
    }
}

fn invalid(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.to_string())
}

fn read_line(r: &mut impl BufRead) -> io::Result<Option<Vec<u8>>> {
    let mut line = Vec::new();
    // Bound line length so a client cannot make us buffer without limit.
    let n = r.take(64 << 10).read_until(b'\n', &mut line)?;
    if n == 0 {
        return Ok(None);
    }
    if line.last() != Some(&b'\n') {
        return Err(invalid("line too long or unterminated"));
    }
    line.pop();
    if line.last() == Some(&b'\r') {
        line.pop();
    }
    Ok(Some(line))
}

fn parse_len(bytes: &[u8], max: usize) -> io::Result<usize> {
    std::str::from_utf8(bytes)
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|&n| n <= max)
        .ok_or_else(|| invalid("bad length"))
}

/// Reads one command. `Ok(None)` on clean EOF.
pub fn read_command(r: &mut impl BufRead) -> io::Result<Option<Vec<Vec<u8>>>> {
    let Some(line) = read_line(r)? else { return Ok(None) };
    if line.first() != Some(&b'*') {
        // Inline command.
        return Ok(Some(
            line.split(|b| b.is_ascii_whitespace()).filter(|s| !s.is_empty()).map(<[u8]>::to_vec).collect(),
        ));
    }
    let n = parse_len(&line[1..], MAX_ARGS)?;
    let mut args = Vec::with_capacity(n.min(64));
    for _ in 0..n {
        let header = read_line(r)?.ok_or_else(|| invalid("unexpected EOF"))?;
        if header.first() != Some(&b'$') {
            return Err(invalid("expected bulk string"));
        }
        let len = parse_len(&header[1..], MAX_BULK)?;
        let mut buf = vec![0u8; len + 2];
        r.read_exact(&mut buf)?;
        if &buf[len..] != b"\r\n" {
            return Err(invalid("bulk string not terminated by CRLF"));
        }
        buf.truncate(len);
        args.push(buf);
    }
    Ok(Some(args))
}

fn write_bulk(out: &mut impl Write, b: &[u8]) -> io::Result<()> {
    write!(out, "${}\r\n", b.len())?;
    out.write_all(b)?;
    out.write_all(b"\r\n")
}

fn write_null(out: &mut impl Write) -> io::Result<()> {
    out.write_all(b"$-1\r\n")
}

fn write_error(out: &mut impl Write, msg: &str) -> io::Result<()> {
    let msg: String = msg.chars().map(|c| if c == '\r' || c == '\n' { ' ' } else { c }).collect();
    write!(out, "-ERR {msg}\r\n")
}

fn arity(args: &[Vec<u8>], ok: bool, out: &mut impl Write) -> io::Result<bool> {
    if !ok {
        let name = String::from_utf8_lossy(&args[0]).to_lowercase();
        write_error(out, &format!("wrong number of arguments for '{name}' command"))?;
    }
    Ok(ok)
}

fn execute(db: &Db, args: &[Vec<u8>], out: &mut impl Write) -> io::Result<()> {
    let cmd = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    let rest = &args[1..];
    let result: crate::Result<()> = (|| {
        match cmd.as_str() {
            "PING" => match rest {
                [] => out.write_all(b"+PONG\r\n")?,
                [m] => write_bulk(out, m)?,
                _ => {
                    arity(args, false, out)?;
                }
            },
            "GET" => {
                if arity(args, rest.len() == 1, out)? {
                    match db.get(&rest[0])? {
                        Some(v) => write_bulk(out, &v)?,
                        None => write_null(out)?,
                    }
                }
            }
            "SET" => {
                if arity(args, rest.len() == 2, out)? {
                    db.put(&rest[0], &rest[1])?;
                    out.write_all(b"+OK\r\n")?;
                }
            }
            "DEL" => {
                if arity(args, !rest.is_empty(), out)? {
                    let mut existed = 0;
                    let mut batch = WriteBatch::new();
                    for k in rest {
                        if db.get(k)?.is_some() {
                            existed += 1;
                        }
                        batch.delete(k);
                    }
                    db.write(batch)?;
                    write!(out, ":{existed}\r\n")?;
                }
            }
            "MSET" => {
                if arity(args, !rest.is_empty() && rest.len().is_multiple_of(2), out)? {
                    let mut batch = WriteBatch::new();
                    for kv in rest.chunks(2) {
                        batch.put(&kv[0], &kv[1]);
                    }
                    db.write(batch)?;
                    out.write_all(b"+OK\r\n")?;
                }
            }
            "MGET" => {
                if arity(args, !rest.is_empty(), out)? {
                    let snap = db.snapshot();
                    write!(out, "*{}\r\n", rest.len())?;
                    for k in rest {
                        match snap.get(k)? {
                            Some(v) => write_bulk(out, &v)?,
                            None => write_null(out)?,
                        }
                    }
                }
            }
            "RANGE" => {
                let limit = match rest {
                    [_, _] => Some(DEFAULT_RANGE_LIMIT),
                    [_, _, l, n] if l.eq_ignore_ascii_case(b"LIMIT") => {
                        std::str::from_utf8(n).ok().and_then(|s| s.parse().ok())
                    }
                    _ => None,
                };
                let Some(limit) = limit else {
                    write_error(out, "usage: RANGE start end [LIMIT n]")?;
                    return Ok(());
                };
                let start =
                    if rest[0] == b"-" { Bound::Unbounded } else { Bound::Included(rest[0].as_slice()) };
                let end =
                    if rest[1] == b"+" { Bound::Unbounded } else { Bound::Excluded(rest[1].as_slice()) };
                let items: Vec<(Vec<u8>, Vec<u8>)> =
                    db.scan::<&[u8], _>((start, end))?.take(limit).collect::<crate::Result<_>>()?;
                write!(out, "*{}\r\n", items.len() * 2)?;
                for (k, v) in items {
                    write_bulk(out, &k)?;
                    write_bulk(out, &v)?;
                }
            }
            "FLUSH" => {
                db.flush()?;
                out.write_all(b"+OK\r\n")?;
            }
            "STATS" | "INFO" => write_bulk(out, db.stats().to_string().as_bytes())?,
            "COMMAND" => out.write_all(b"*0\r\n")?,
            "QUIT" => out.write_all(b"+OK\r\n")?,
            _ => write_error(out, &format!("unknown command '{}'", cmd.to_lowercase()))?,
        }
        Ok(())
    })();
    match result {
        Ok(()) => Ok(()),
        // Engine errors become error replies; if the socket itself is broken, writing the reply
        // fails too and the connection ends.
        Err(e) => write_error(out, &e.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_resp_and_inline() {
        let mut r = io::Cursor::new(b"*2\r\n$3\r\nGET\r\n$5\r\nhe\r\nl\r\nPING  hi \r\n".to_vec());
        assert_eq!(read_command(&mut r).unwrap().unwrap(), vec![b"GET".to_vec(), b"he\r\nl".to_vec()]);
        assert_eq!(read_command(&mut r).unwrap().unwrap(), vec![b"PING".to_vec(), b"hi".to_vec()]);
        assert!(read_command(&mut r).unwrap().is_none());
        let mut bad = io::Cursor::new(b"*1\r\n$5\r\nab\r\n".to_vec());
        assert!(read_command(&mut bad).is_err());
    }
}
