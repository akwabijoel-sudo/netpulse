# netpulse

High-speed async TCP port scanner, service banner grabber, and latency profiler in Rust.

## Usage
```bash
cargo run --release -- --target scanme.nmap.org --start 20 --end 85
cargo run --release -- --target 127.0.0.1 --start 1 --end 10000 --json
```
