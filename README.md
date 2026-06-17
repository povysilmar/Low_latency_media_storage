# Low-Latency HTTP Media Store (Rust)

A high-performance, video-optimized HTTP object storage server built in Rust. Designed specifically for low-latency livestreaming (e.g., MPEG-DASH, HLS) with support for chunked transfer encoding and real-time data availability.

## Overview

This project implements a highly concurrent, memory-only HTTP storage server conceptually similar to AWS Elemental MediaStore. It allows video encoders (like FFmpeg) to write data via HTTP `PUT` using chunked transfer encoding, while simultaneously allowing thousands of players to read the data via HTTP `GET` with minimal latency, even before the initial `PUT` request has finished.

## Key Features

* **Real-time Streaming:** Video segments are immediately available for `GET` requests the millisecond the first bytes are received.
* **Custom Routing & Method:** Supports standard `PUT`, `GET`, and `DELETE`, plus a custom `LIST` method for optimized, hierarchical prefix searching of active streams.
* **TCP Half-Close Support:** Custom integration with the Hyper HTTP runtime to properly handle `EOF` and TCP half-close signals from streaming clients (e.g., FFmpeg) without dropping connections.

## Architecture Highlights

This server was built from the ground up to handle a massively read-heavy workload (hundreds of encoders, tens of thousands of players) without bottlenecks.

* **Dual-Storage Engine:**
    * **Blob Storage:** Uses `DashMap` to store video chunks for O(1) access times during high-throughput `GET` and `PUT` operations.
    * **Hierarchical Index:** Implements a custom directory tree using `BTreeMap` and `BTreeSet` with hand-over-hand `RwLock` synchronization. This allows for lightning-fast O(log N) prefix searches (for the `LIST` method) without blocking concurrent write operations.
* **Zero-Copy Architecture:** Video data is stored and distributed using `bytes::Bytes`. When multiple clients request the same video stream, data is never duplicated in memory; only reference counters (`Arc`) are incremented.
* **Lock-Free State Management:** Stream completion status is tracked using `AtomicBool` with precise memory ordering (`Acquire`/`Release`). This eliminates the need for software locks (`Mutex`) during the critical read-loop, maximizing CPU cache efficiency.

## How to Run

1. Clone the repository and run the server:
```bash
cargo run
```
2. Start a livestream using FFmpeg (simulating an encoder):
```shell
ffmpeg \
   -loglevel verbose \
   \
   -re \
   -f lavfi \
   -i pal100bars=size=1280x720:rate=25 \
   \
   -vf "drawtext='text=T %{localtime\:%X.%N}\ | F %{frame_num}:\
   fontsize=72:\
   fontcolor=black:\
   box=1:\
   boxcolor=white:\
   font=monospace:\
   y=324:x=50:\
   boxborderw=10:\
   bordercolor=white'" \
   \
   -c:v libx264 \
   -preset ultrafast \
   -profile baseline \
   -b:v 10M \
   \
   -dash_segment_type mp4 \
   -ldash true \
   -method PUT \
   -window_size 20 \
   -streaming true \
   -seg_duration 15 \
   -remove_at_exit true \
   -target_latency 1s \
   -use_timeline false \
   -frag_type every_frame \
   -utc_timing_url 'http://time.akamai.com?iso&amp;ms' \
   -format_options 'movflags=cmaf' \
   -timeout 0.5 \
   -write_prft 1 \
   \
   http://127.0.0.1:8080/foo/bar/main.mpd
```
3. Watch the stream in a player (e.g. https://reference.dashif.org/dash.js/nightly/samples/dash-if-reference-player/index.html)
   * Put the stream (e.g. http://127.0.0.1:8080/foo/bar/main.mpd) URL in the stream field.


## Future Improvements
* **Garbage Collection:** Implement an asynchronous background worker (TTL mechanism) to safely drop streams that haven't received a DELETE request or haven't been accessed in a specific timeframe.
* **Authentication:** Add middleware for verifying encoder credentials and restricting PUT/DELETE access.