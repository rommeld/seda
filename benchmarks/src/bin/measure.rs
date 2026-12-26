use std::{net::SocketAddr, process::Stdio, time::Duration};

use anyhow::{Context, Result, ensure};
use http::{Request, StatusCode, header::CONTENT_TYPE};
use http_body_util::{BodyExt, Empty};
use hyper::{body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use seda_bench::{LIVE_EVENTS, PAGE, SLOW_EVENTS, SSE, message, room};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpSocket, TcpStream},
    process::Command,
    task::JoinSet,
    time::{Instant, sleep_until, timeout},
};

const SHOW: &str = "/rooms/42";
const LIVE: &str = "/rooms/42/live";
const SLOW: &str = "/rooms/42/live?slow";
const FIRST_COMMENT: &str = ": ready\n\n";
const CLIENTS: usize = 16;
const READERS: usize = 64;

type Client = http1::SendRequest<Empty<Bytes>>;

async fn connect(address: SocketAddr) -> Result<Client> {
    let socket = TcpStream::connect(address).await?;
    socket.set_nodelay(true)?;
    let (client, connection) = http1::handshake(TokioIo::new(socket)).await?;
    tokio::spawn(connection);
    Ok(client)
}

async fn fetch(client: &mut Client, path: &str) -> Result<(Duration, Vec<u8>)> {
    let request = Request::get(path)
        .header("host", "localhost")
        .body(Empty::new())?;
    let start = Instant::now();
    let response = client.send_request(request).await?;
    ensure!(
        response.status() == StatusCode::OK,
        "{path}: {}",
        response.status()
    );
    let expected = if path == SHOW { PAGE } else { SSE };
    ensure!(
        response
            .headers()
            .get(CONTENT_TYPE)
            .is_some_and(|v| v == expected),
        "{path}: wrong content type"
    );
    let mut body = response.into_body();
    let mut bytes = Vec::new();
    let mut first = None;
    while let Some(frame) = body.frame().await {
        if let Ok(data) = frame?.into_data() {
            bytes.extend_from_slice(&data);
            if path != SHOW && first.is_none() && bytes.len() >= FIRST_COMMENT.len() {
                ensure!(
                    bytes.starts_with(FIRST_COMMENT.as_bytes()),
                    "wrong first comment"
                );
                first = Some(start.elapsed());
            }
        }
    }
    let elapsed = if path == SHOW {
        start.elapsed()
    } else {
        first.context("missing first comment")?
    };
    Ok((elapsed, bytes))
}

async fn verify(address: SocketAddr) -> Result<()> {
    let mut client = connect(address).await?;
    ensure!(
        fetch(&mut client, SHOW).await?.1 == room(42).as_bytes(),
        "wrong HTML"
    );
    for (path, count) in [(LIVE, LIVE_EVENTS), (SLOW, SLOW_EVENTS)] {
        let mut expected = FIRST_COMMENT.to_owned();
        for i in 1..=count {
            expected.push_str(&format!("data: {}\n\n", message(i, path == SLOW)));
        }
        ensure!(
            fetch(&mut client, path).await?.1 == expected.as_bytes(),
            "{path}: wrong SSE sequence"
        );
    }
    Ok(())
}

async fn measure(address: SocketAddr, path: &'static str, requests: usize) -> Result<()> {
    let mut clients = Vec::new();
    for _ in 0..CLIENTS {
        clients.push(connect(address).await?);
    }
    let mut tasks = JoinSet::new();
    let start = Instant::now();
    for mut client in clients {
        tasks.spawn(async move {
            let mut timings = Vec::with_capacity(requests);
            for _ in 0..requests {
                timings.push(fetch(&mut client, path).await?.0);
            }
            Ok::<_, anyhow::Error>(timings)
        });
    }
    let mut times = Vec::with_capacity(requests * CLIENTS);
    while let Some(result) = tasks.join_next().await {
        times.extend(result??);
    }
    let elapsed = start.elapsed().as_secs_f64();
    times.sort_unstable();
    let micros = |percent: usize| times[times.len() * percent / 100 - 1].as_secs_f64() * 1e6;
    println!(
        "{path}: p50={:.1} us p99={:.1} us {:.0} req/s",
        micros(50),
        micros(99),
        times.len() as f64 / elapsed
    );
    Ok(())
}

async fn rss(pid: u32) -> Result<u64> {
    let output = Command::new("ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .output()
        .await?;
    ensure!(output.status.success(), "cannot sample server RSS");
    Ok(std::str::from_utf8(&output.stdout)?.trim().parse()?)
}

async fn slow_readers(
    address: SocketAddr,
    pid: u32,
    readers_count: usize,
) -> Result<Vec<TcpStream>> {
    let idle = rss(pid).await?;
    let mut readers = Vec::new();
    let request = format!("GET {SLOW} HTTP/1.1\r\nHost: localhost\r\n\r\n");
    for _ in 0..readers_count {
        let socket = TcpSocket::new_v4()?;
        socket.set_recv_buffer_size(16 * 1024)?;
        let mut reader = socket.connect(address).await?;
        reader.write_all(request.as_bytes()).await?;
        readers.push(reader);
    }
    let mut peak = idle;
    let start = Instant::now();
    for step in 1..=60 {
        sleep_until(start + Duration::from_millis(50 * step)).await;
        for reader in &mut readers {
            let mut bytes = [0; 1024];
            reader.read_exact(&mut bytes).await?;
            if step == 1 {
                ensure!(bytes.starts_with(b"HTTP/1.1 200 "), "slow request failed");
            }
        }
        if step % 4 == 0 {
            peak = peak.max(rss(pid).await?);
        }
    }
    println!(
        "{readers_count} slow readers: idle={idle} KiB peak={peak} KiB growth={} KiB",
        peak - idle
    );
    Ok(readers)
}

async fn stats(address: SocketAddr) -> Result<[usize; 7]> {
    let response = connect(address)
        .await?
        .send_request(
            Request::get("/stats")
                .header("host", "localhost")
                .body(Empty::new())?,
        )
        .await?;
    ensure!(response.status() == StatusCode::OK, "missing Writer stats");
    let bytes = response.into_body().collect().await?.to_bytes();
    let values = std::str::from_utf8(&bytes)?
        .split_whitespace()
        .map(str::parse)
        .collect::<Result<Vec<_>, _>>()?;
    values.try_into().map_err(|_| anyhow::anyhow!("bad stats"))
}

async fn run() -> Result<()> {
    let binary = std::env::args_os()
        .nth(1)
        .context("usage: measure SERVER_BINARY [--writer]")?;
    let writer = std::env::args().nth(2).as_deref() == Some("--writer");
    let mut command = Command::new(binary);
    if std::env::args().nth(2).as_deref() == Some("--hyper") {
        command.arg("--hyper");
    }
    let mut server = command.stdout(Stdio::piped()).kill_on_drop(true).spawn()?;
    let pid = server.id().context("server exited")?;
    let mut address = String::new();
    BufReader::new(server.stdout.take().context("missing server stdout")?)
        .read_line(&mut address)
        .await?;
    let address = address.trim().parse()?;
    if std::env::var("SEDA_ROWS").as_deref() == Ok("0") {
        ensure!(
            fetch(&mut connect(address).await?, SHOW).await?.1 == room(42).as_bytes(),
            "small body"
        );
        measure(address, SHOW, 1000).await?;
        server.kill().await?;
        return Ok(());
    }
    verify(address).await?;
    measure(
        address,
        SHOW,
        if std::env::var_os("SEDA_CASE").is_some() {
            1000
        } else {
            10_000
        },
    )
    .await?;
    measure(address, LIVE, 25).await?;
    let before = if writer {
        Some(stats(address).await?)
    } else {
        None
    };
    let mixed = std::env::var_os("SEDA_CASE").is_some();
    let count = if mixed { READERS - CLIENTS } else { READERS };
    let readers = slow_readers(address, pid, count).await?;
    if mixed {
        measure(address, LIVE, 2).await?;
        measure(address, LIVE, 2).await?;
    }
    if let Some(before) = before {
        ensure!(
            before[..4] == [64, 64, 0, 0],
            "preflight leaked resources: {before:?}"
        );
        let during = stats(address).await?;
        ensure!(
            during[..2] == [READERS - count, READERS - count] && during[2] > 0,
            "missing slow readers: {during:?}"
        );
        drop(readers);
        timeout(Duration::from_secs(2), async {
            loop {
                let after = stats(address).await?;
                if after[..4] == before[..4] {
                    let [bodies, producers, _, _, bytes, frames, active] = after;
                    ensure!(bytes <= READERS * 16384 && frames <= READERS * 4 && active == READERS, "invalid peaks: {after:?}");
                    println!("peaks: {bytes} bytes, {frames} frames, {active} producers. Restored: {bodies} bodies, {producers} producers, 0 queued");
                    return Ok::<_, anyhow::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.context("permits not restored after disconnect")??;
    } else {
        drop(readers);
    }
    timeout(Duration::from_secs(2), async {
        loop {
            let res = connect(address)
                .await?
                .send_request(
                    Request::get("/tasks")
                        .header("host", "localhost")
                        .body(Empty::new())?,
                )
                .await?;
            ensure!(res.status() == 200, "no runtime metrics");
            let bytes = res.collect().await?.to_bytes();
            if bytes == "1" {
                println!("remaining tasks excluding probe: 0");
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .context("tasks retained")??;
    let cpu = Command::new("ps")
        .args(["-o", "time=", "-p", &pid.to_string()])
        .output()
        .await?;
    ensure!(cpu.status.success(), "server exited");
    println!("server CPU {}", std::str::from_utf8(&cpu.stdout)?.trim());
    server.kill().await?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    timeout(Duration::from_secs(60), run()).await?
}
