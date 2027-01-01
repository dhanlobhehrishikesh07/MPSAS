# A5 part 25 notes: Section 7F guide (ElasticWorkerPool), read in full

## Guide against code
The guide proposes file-level pools with no semaphore. The shipped code differs: the two upload pools run chunks,
SYNC_DISPATCH_POOL runs upload files, DOWNLOAD_POOL runs download files and DOWNLOAD_CHUNK_POOL runs their chunks.
The guide is marked History, so the different shape is not a finding by itself.

- 7F.4, 7F.5 large files have their own pool: upload files of all sizes wait in one dispatch pool, and each holds a
  worker until its last chunk ends. With every worker on a large file, a small file does not start although the small
  pool is idle: F-142 (simulated).
- Receive side: all sizes share one chunk pool, first in first out. A one-chunk file started after a 100-chunk file was
  fetched 101st of 101: F-143 (simulated). The guide does not ask for a second download pool.
- 7F.1, 7F.5 receiver is ungated: no longer so; DOWNLOAD_POOL and DOWNLOAD_CHUNK_POOL are resized each tick (reading).
- 7F.8 never resize to 0: ElasticWorkerPool.resize floors at 1 (reading).

## Already recorded (not repeated)
Sizes of the pools F-015; admission not fed by transfer results F-011; a stuck download holding a worker F-022;
refused chunk work never reported F-086; upload cases in the resize test F-112.

## Tests
With pytest: test_worker_pool 10, badges 6, shrink_under_backlog 1, shutdown 14, thread_registry 13,
phase1_resize_under_load 3, sync_ops_section1j 3: all pass. None catches F-142 or F-143.
