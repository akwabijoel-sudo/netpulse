use clap::Parser;
use serde::Serialize;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{lookup_host, TcpStream};
use tokio::sync::Semaphore;

#[derive(Parser, Debug)]
#[command(name = "netpulse", version = "0.2.0", about = "High-speed async TCP port, banner & latency profiler")]
struct Args {
    /// Target hostname or IP address
    #[arg(short, long)]
    target: String,

    /// Start of port range
    #[arg(long, default_value_t = 1)]
    start: u16,

    /// End of port range
    #[arg(long, default_value_t = 1024)]
    end: u16,

    /// Connection timeout in milliseconds
    #[arg(long, default_value_t = 500)]
    timeout: u64,

    /// Max concurrent connections
    #[arg(short, long, default_value_t = 200)]
    concurrency: usize,

    /// Output results as JSON
    #[arg(long, default_value_t = false)]
    json: bool,
}

#[derive(Serialize, Debug, PartialEq)]
pub struct PortResult {
    pub port: u16,
    pub open: bool,
    pub latency_ms: f64,
    pub banner: Option<String>,
}

#[derive(Serialize, Debug)]
struct ScanReport {
    target: String,
    scanned_ports: usize,
    open_ports: Vec<PortResult>,
    total_duration_ms: f64,
}

async fn grab_banner(stream: &mut TcpStream, port: u16, timeout_ms: u64) -> Option<String> {
    if matches!(port, 80 | 8080 | 8000 | 3000) {
        let _ = stream.write_all(b"HEAD / HTTP/1.0\r\n\r\n").await;
    }

    let mut buf = [0u8; 256];
    let read_res = tokio::time::timeout(
        Duration::from_millis(timeout_ms.max(1000)),
        stream.read(&mut buf),
    )
    .await;

    if let Ok(Ok(n)) = read_res {
        if n > 0 {
            let raw = String::from_utf8_lossy(&buf[..n]);
            let first_line = raw.lines().next().unwrap_or("").trim().to_string();
            if !first_line.is_empty() {
                return Some(first_line);
            }
        }
    }
    None
}

pub async fn check_port(addr: SocketAddr, port: u16, timeout_ms: u64) -> PortResult {
    let mut target_addr = addr;
    target_addr.set_port(port);

    let start = Instant::now();
    let res = tokio::time::timeout(
        Duration::from_millis(timeout_ms),
        TcpStream::connect(target_addr),
    )
    .await;

    let elapsed = (start.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;

    match res {
        Ok(Ok(mut stream)) => {
            let banner = grab_banner(&mut stream, port, timeout_ms).await;
            PortResult {
                port,
                open: true,
                latency_ms: elapsed,
                banner,
            }
        }
        _ => PortResult {
            port,
            open: false,
            latency_ms: elapsed,
            banner: None,
        },
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let scan_start = Instant::now();

    let lookup_target = format!("{}:0", args.target);
    let resolved_addr = lookup_host(&lookup_target)
        .await?
        .next()
        .ok_or("Could not resolve target host")?;

    let semaphore = Arc::new(Semaphore::new(args.concurrency));
    let mut handles = Vec::new();

    for port in args.start..=args.end {
        let permit = semaphore.clone().acquire_owned().await?;
        let addr = resolved_addr;
        let timeout = args.timeout;

        handles.push(tokio::spawn(async move {
            let result = check_port(addr, port, timeout).await;
            drop(permit);
            result
        }));
    }

    let mut open_ports = Vec::new();
    for handle in handles {
        let res = handle.await?;
        if res.open {
            open_ports.push(res);
        }
    }

    open_ports.sort_by_key(|p| p.port);
    let total_ms = (scan_start.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;
    let scanned_count = (args.end - args.start + 1) as usize;

    if args.json {
        let report = ScanReport {
            target: args.target,
            scanned_ports: scanned_count,
            open_ports,
            total_duration_ms: total_ms,
        };
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        println!("Target: {} ({})", args.target, resolved_addr.ip());
        println!("Scanned {} ports in {:.2} ms\n", scanned_count, total_ms);
        if open_ports.is_empty() {
            println!("No open ports found in range {}-{}.", args.start, args.end);
        } else {
            println!("{:<8} {:<8} {:<12} {}", "PORT", "STATE", "LATENCY", "BANNER");
            for p in open_ports {
                println!(
                    "{:<8} {:<8} {:<12} {}",
                    p.port,
                    "OPEN",
                    format!("{:.2} ms", p.latency_ms),
                    p.banner.unwrap_or_else(|| "-".to_string())
                );
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn test_detects_open_port_and_banner() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            if let Ok((mut socket, _)) = listener.accept().await {
                let _ = socket.write_all(b"NETPULSE-TEST-SERVER 1.0\r\n").await;
            }
        });

        let result = check_port(addr, addr.port(), 500).await;
        assert!(result.open);
        assert_eq!(result.banner.as_deref(), Some("NETPULSE-TEST-SERVER 1.0"));
    }
}
