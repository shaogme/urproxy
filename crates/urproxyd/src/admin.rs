use std::{
    io::{self, ErrorKind, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    thread,
    time::{Duration, Instant},
};

use urproxy_metrics::Metrics;
use urproxy_route::Routes;

pub(crate) struct AdminServer {
    listener: TcpListener,
}

impl AdminServer {
    pub(crate) fn bind(address: SocketAddr) -> io::Result<Self> {
        if !address.ip().is_loopback() {
            return Err(ErrorKind::InvalidInput.into());
        }
        let listener = TcpListener::bind(address)?;
        listener.set_nonblocking(true)?;
        Ok(Self { listener })
    }

    pub(crate) fn serve(
        &self,
        metrics: &Metrics,
        routes: &Routes,
        mut stop: impl FnMut() -> io::Result<bool>,
    ) -> io::Result<()> {
        while !stop()? {
            match self.listener.accept() {
                Ok((stream, peer)) if peer.ip().is_loopback() => {
                    let _ = Self::answer(stream, metrics, routes);
                }
                Ok(_) => {}
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10))
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    fn answer(mut stream: TcpStream, metrics: &Metrics, routes: &Routes) -> io::Result<()> {
        let limit = Duration::from_millis(150);
        let start = Instant::now();
        let mut buf = [0u8; 2048];
        let mut used = 0;
        while !buf[..used].windows(4).any(|w| w == b"\r\n\r\n") {
            if used == buf.len() {
                return Self::respond(&mut stream, 431, "text/plain", "header limit\n");
            }
            let Some(remaining) = limit.checked_sub(start.elapsed()).filter(|d| !d.is_zero())
            else {
                return Ok(());
            };
            stream.set_read_timeout(Some(remaining))?;
            let n = stream.read(&mut buf[used..])?;
            if n == 0 {
                return Ok(());
            }
            used += n;
        }
        let line = buf[..used]
            .split(|&b| b == b'\r')
            .next()
            .unwrap_or_default();
        match line {
            b"GET /ready HTTP/1.1" | b"GET /ready HTTP/1.0" => {
                if metrics.ready(routes.any_healthy()) {
                    Self::respond(&mut stream, 200, "text/plain", "ready\n")
                } else {
                    Self::respond(&mut stream, 503, "text/plain", "not ready\n")
                }
            }
            b"GET /metrics HTTP/1.1" | b"GET /metrics HTTP/1.0" => {
                let mut body = String::with_capacity(8192);
                metrics
                    .write_prometheus(routes.any_healthy(), &mut body)
                    .map_err(io::Error::other)?;
                Self::respond(&mut stream, 200, "text/plain; version=0.0.4", &body)
            }
            _ => Self::respond(&mut stream, 404, "text/plain", "not found\n"),
        }
    }

    fn respond(stream: &mut TcpStream, status: u16, content: &str, body: &str) -> io::Result<()> {
        stream.set_write_timeout(Some(Duration::from_millis(150)))?;
        write!(
            stream,
            "HTTP/1.1 {status} \r\nConnection: close\r\nContent-Type: {content}\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
    }
}
