Read Caching
============

When you open an object for reading (``mode="rb"`` or text mode, which wraps a
binary handle), ``gcsfs`` attaches a per-file read cache selected by
``cache_type``. The cache controls how byte ranges are buffered and prefetched
from Google Cloud Storage (GCS) across ``read()`` and ``seek()`` calls on both
``GCSFile`` (standard and HNS buckets) and ``ZonalFile`` (Rapid/zonal buckets
and buckets with Rapid Cache Ultra).

``gcsfs`` uses ``cache_type="adaptive"`` by default (backed by
``fsspec.caching.AdaptiveReadaheadCache``), and supports the standard
``fsspec`` read caches along with its own ``"readahead_chunked"`` cache for
gRPC reads.

.. note::

   Per-file read caching (``cache_type``) is separate from:

   - **Directory listing caching**, controlled by ``use_listings_cache``,
     ``cache_timeout`` / ``listings_expiry_time``, and ``max_paths`` on
     ``GCSFileSystem``.
   - **Whole-file caching wrappers** in ``fsspec`` (such as ``simplecache::``,
     ``filecache::``, and ``blockcache::`` URL chaining), which cache entire
     objects or blocks locally across separate ``open()`` calls.

Quick Reference
---------------

.. list-table::
   :header-rows: 1
   :widths: 16 18 30 18 18

   * - ``cache_type``
     - Class
     - Best For
     - Footprint (per open file)
     - Key Options
   * - ``"adaptive"`` *(default)*
     - ``AdaptiveReadaheadCache``
     - Sequential, large streaming, and mixed sequential/random reads
     - Dynamic, up to ``max_prefetch_size`` (default 256 MiB)
     - ``max_prefetch_size``, ``concurrency``
   * - ``"none"``
     - ``BaseCache``
     - Pure random non-overlapping reads; callers issuing exact byte ranges; strict memory limits
     - None (pass-through)
     - None
   * - ``"readahead"``
     - ``ReadAheadCache``
     - Many small sequential reads needing a simple, fixed buffer with no background tasks
     - Requested read + ``block_size``
     - ``block_size``
   * - ``"readahead_chunked"``
     - ``ReadAheadChunked``
     - Sequential reads on Rapid/zonal or Rapid Cache Ultra buckets matching ``block_size`` to reduce copy overhead
     - Requested read + ``block_size``
     - ``block_size``
   * - ``"bytes"``
     - ``BytesCache``
     - Forward-progressing semi-random reads with small overlaps or short backward seeks
     - Single buffer (trimmed when ``trim=True``)
     - ``block_size``, ``trim``
   * - ``"blockcache"``
     - ``BlockCache``
     - Repeated or clustered random reads whose working set fits in RAM
     - Up to ``block_size * maxblocks`` (default 160 MiB)
     - ``block_size``, ``maxblocks``
   * - ``"background"``
     - ``BackgroundBlockCache``
     - Mostly sequential reads that also revisit recent blocks, with bounded LRU memory
     - Up to ``block_size * maxblocks`` + 1 worker thread
     - ``block_size``, ``maxblocks``
   * - ``"first"``
     - ``FirstChunkCache``
     - Repeated header reads followed by random or single-pass body reads
     - Up to ``min(block_size, size)``
     - ``block_size``
   * - ``"all"``
     - ``AllBytes``
     - Small files read completely or sought across repeatedly
     - Full object size in RAM
     - ``data`` (optional)
   * - ``"mmap"``
     - ``MMapCache``
     - Repeated random reads on large files whose working set exceeds RAM (POSIX)
     - Sparse local disk file up to object size
     - ``block_size``, ``location``, ``blocks``, ``multi_fetcher``
   * - ``"parts"``
     - ``KnownPartsOfAFile``
     - Serving pre-fetched byte ranges without issuing GCS requests
     - Size of supplied ``data`` dict
     - ``data``, ``strict``

Configuring ``cache_type`` and ``block_size``
---------------------------------------------

You can configure read caching per file, per filesystem instance, or via
environment variables:

Per file
~~~~~~~~

Pass ``cache_type``, ``block_size``, and optional ``cache_options`` to
``open()``:

.. code-block:: python

   import gcsfs

   fs = gcsfs.GCSFileSystem(project="my-google-project")

   # Disable caching for scattered, non-overlapping random reads
   with fs.open("my-bucket/data.bin", "rb", cache_type="none") as f:
       f.seek(1_000_000)
       chunk = f.read(4096)

   # Use readahead with a 16 MiB buffer
   with fs.open(
       "my-bucket/data.bin",
       "rb",
       cache_type="readahead",
       block_size=16 * 1024 * 1024,
   ) as f:
       data = f.read()

   # Use an LRU block cache with 1 MiB blocks and at most 64 blocks (64 MiB)
   with fs.open(
       "my-bucket/indexed.bin",
       "rb",
       cache_type="blockcache",
       block_size=1024 * 1024,
       cache_options={"maxblocks": 64},
   ) as f:
       f.seek(512_000)
       sample = f.read(4096)

Per filesystem
~~~~~~~~~~~~~~

Set ``cache_type`` (added in ``gcsfs`` 2026.12.0) and/or ``block_size`` on
``GCSFileSystem`` (including ``ExtendedGcsFileSystem``) to apply defaults to
every ``open()`` call that does not override them:

.. code-block:: python

   import fsspec
   import gcsfs

   fs = gcsfs.GCSFileSystem(
       project="my-google-project",
       cache_type="none",
       block_size=16 * 1024 * 1024,
   )

   # Uses cache_type="none" from the filesystem
   with fs.open("my-bucket/data.bin", "rb") as f:
       ...

   # Overrides cache_type for this call only
   with fs.open("my-bucket/stream.bin", "rb", cache_type="adaptive") as f:
       ...

   # Also works through fsspec.open() or storage_options={"cache_type": "none"}
   with fsspec.open("gs://my-bucket/data.bin", "rb", cache_type="none") as f:
       ...

.. note::

   Setting ``block_size`` on ``GCSFileSystem`` also changes the default write
   buffer size for ``"wb"`` and ``"xb"`` opens. In read mode, the default
   ``block_size`` is ``5 * 2**20`` (5 MiB), and the 256 KiB (``2**18``) minimum
   enforced on writes does not apply.

Via environment variables
~~~~~~~~~~~~~~~~~~~~~~~~~

Because ``gcsfs`` uses ``fsspec`` configuration, constructor arguments for
``GCSFileSystem`` can be set with ``FSSPEC_GCS_*`` (or ``FSSPEC_GS_*``; if
both are set, ``FSSPEC_GCS_*`` takes precedence) **before** importing
``fsspec`` or ``gcsfs``:

.. code-block:: bash

   export FSSPEC_GCS_CACHE_TYPE=none
   export FSSPEC_GCS_BLOCK_SIZE=16777216  # 16 MiB (in bytes)

To disable only the default ``"adaptive"`` prefetcher and fall back to
``"readahead"`` when ``cache_type`` is not set, you can alternatively export
``USE_EXPERIMENTAL_ADAPTIVE_PREFETCHING=false`` or pass
``use_experimental_adaptive_prefetching=False`` to ``open()``. (Note: this flag
was ignored in the ``2026.10.x`` releases and restored in ``2026.12.0``.)

Resolution order
~~~~~~~~~~~~~~~~

When opening a file in read mode, ``gcsfs`` resolves the cache type in this
order:

1. Explicit ``cache_type`` passed to ``open()``.
2. ``cache_type`` configured on ``GCSFileSystem`` (including via
   ``FSSPEC_GCS_CACHE_TYPE``).
3. If neither is set and ``use_experimental_adaptive_prefetching=False`` or
   ``USE_EXPERIMENTAL_ADAPTIVE_PREFETCHING=false``, ``"readahead"``.
4. Otherwise, ``"adaptive"``.

.. warning::

   Pass the string ``cache_type="none"``—not Python ``None``—to disable
   caching. In ``gcsfs``, ``cache_type=None`` means "unset" and falls back to
   the filesystem default or ``"adaptive"``. Passing an unrecognized cache type
   name raises ``KeyError``.

Cache Types
-----------

``"adaptive"`` (default)
~~~~~~~~~~~~~~~~~~~~~~~~

- **Class:** ``fsspec.caching.AdaptiveReadaheadCache`` (requires ``fsspec>=2026.9.0``)
- **How it works:** Runs an asynchronous background prefetcher wired directly
  to ``gcsfs``'s native async range fetcher. It tracks recent read sizes,
  scales the prefetch window linearly with the sequential read streak, and
  splits prefetches across concurrent requests. On a seek outside the buffered
  window, it drops the buffer and restarts the producer at the new offset. If
  the background prefetcher cannot be initialized, it falls back to
  ``ReadAheadCache``.
- **Options:** ``max_prefetch_size`` (default ``256 * 1024 * 1024``, 256 MiB
  per open file in ``gcsfs``) and ``concurrency`` (default ``4``, configurable
  via ``DEFAULT_GCSFS_CONCURRENCY``). Both can be passed to ``open()`` directly
  or inside ``cache_options``; if both are supplied, ``cache_options`` takes
  precedence. ``block_size`` is not used while the background prefetcher is
  active (it applies only on fallback to ``ReadAheadCache``).
- **When to use:** General-purpose reads, large sequential scans, model and
  checkpoint loading, sharded dataset streaming, and workloads that mix
  sequential phases with occasional seeks. Lower ``max_prefetch_size`` when
  many files are open concurrently across workers to cap memory use.
- **When to avoid:** Strictly random, non-overlapping reads (prefer ``"none"``
  to avoid background producer restarts and any speculative fetch), or tight
  memory/latency scenarios where you want zero background activity.

See :doc:`prefetcher` for architecture details, memory-tuning guidance, and
benchmark results.

``"none"``
~~~~~~~~~~

- **Class:** ``fsspec.caching.BaseCache``
- **How it works:** Pass-through cache with no buffering or prefetching. Every
  ``read()`` fetches only the exact requested ``[start, end)`` range from GCS
  and retains nothing between calls.
- **Options:** None.
- **When to use:**

  - **Pure random, non-overlapping reads** where each read jumps to a new
    offset and prefetched bytes would be discarded.
  - **Callers that manage their own range reads and buffering** (such as format
    readers that already compute exact byte offsets) when you want to avoid
    double-buffering or over-fetching.
  - **Strict memory budgets** with many concurrently open files.
  - **Benchmarking or debugging** raw GCS request latency without cache
    effects.

- **When to avoid:** Many small sequential reads (for example, ``readline()``
  or tiny ``read()`` calls), where every call becomes a separate network
  round-trip.

``"readahead"``
~~~~~~~~~~~~~~~

- **Class:** ``fsspec.caching.ReadAheadCache``
- **How it works:** Maintains a single contiguous in-memory buffer. If a read
  fits inside the buffer, it is served immediately. On a miss or partial hit,
  it fetches from the first missing byte through
  ``min(size, end + block_size)``—so ``block_size`` is the number of extra
  bytes read ahead beyond the requested range—and replaces the previous buffer.
- **Options:** Controlled by ``block_size`` (default 5 MiB) on ``open()`` or
  ``GCSFileSystem``. Takes no ``cache_options``.
- **When to use:** Many small sequential reads where you want a simple,
  synchronous, fixed-size buffer with no background async tasks or threads, or
  when matching the pre-2026.8.0 ``gcsfs`` default.
- **When to avoid:** Random reads (every miss over-fetches up to ``block_size``
  unused bytes and discards the previous window), or workloads that repeatedly
  revisit distant offsets.

``"readahead_chunked"``
~~~~~~~~~~~~~~~~~~~~~~~

- **Class:** ``gcsfs.caching.ReadAheadChunked``
- **How it works:** Preserves the same single-window semantics as
  ``"readahead"`` (retaining the window until a miss or a backward seek before
  its start), but fetches the requested range and the trailing ``block_size``
  readahead range as separate chunks via ``ZonalFile``'s vector read path
  (``chunk_lengths``) and stores them in a ``deque`` of ``bytes`` objects. When
  a subsequent read matches a stored chunk exactly, it returns that ``bytes``
  object directly without copying or slicing.
- **Options:** Controlled by ``block_size`` (default 5 MiB). Takes no
  ``cache_options``.
- **When to use:** Sequential reads on **Rapid/zonal buckets or buckets with
  Rapid Cache Ultra** where reads align with ``block_size`` and reducing CPU
  and memory-copy overhead matters (and you prefer fixed readahead over
  ``"adaptive"``).
- **When to avoid:** Random reads, or any bucket served over the standard HTTP
  path (``GCSFile``).

.. warning::

   ``"readahead_chunked"`` is only supported on the gRPC read path
   (``ZonalFile``, used for Rapid/zonal buckets and buckets with Rapid Cache
   Ultra when ``ExtendedGcsFileSystem`` is enabled). Using it on standard or
   HNS buckets without Rapid Cache Ultra fails on read because
   ``GCSFile._fetch_range`` does not accept ``chunk_lengths`` (and raises
   ``KeyError`` on open if ``gcsfs.zonal_file`` has not been imported).

``"bytes"``
~~~~~~~~~~~

- **Class:** ``fsspec.caching.BytesCache``
- **How it works:** Holds a single contiguous ``bytes`` buffer with
  ``block_size`` read-ahead. Unlike ``"readahead"``, if a read extends slightly
  past the end of the buffer or starts slightly before it (within
  ``block_size``), it fetches only the missing delta and concatenates it onto
  the existing buffer rather than discarding everything. Larger jumps replace
  the buffer.
- **Options:** Controlled by ``block_size`` (default 5 MiB), plus
  ``cache_options={"trim": True}`` (default ``True``). When ``trim=True``,
  leading blocks are dropped as the buffer grows past ``block_size``.
- **When to use:** Forward-progressing, semi-random reads with small overlaps
  or occasional short backward seeks within ``block_size``.
- **When to avoid:** Wide random seeks across large files (which replace and
  over-fetch on each jump), or very large files with ``trim=False`` (which
  lets the buffer grow without bound). Note also that concatenating ``bytes``
  copies the buffer on partial misses.

``"blockcache"``
~~~~~~~~~~~~~~~~

- **Class:** ``fsspec.caching.BlockCache``
- **How it works:** Partitions the file into fixed, aligned blocks of size
  ``block_size`` and stores fetched blocks in an LRU cache of up to
  ``maxblocks`` entries (maximum memory is approximately
  ``block_size * maxblocks``, or 160 MiB at the default 5 MiB block size and 32
  blocks). Each uncached block is fetched individually as a full ``block_size``
  request (multi-block misses are not coalesced into a single request).
- **Options:** Controlled by ``block_size`` (default 5 MiB) and
  ``cache_options={"maxblocks": 32}`` (default ``32``).
- **When to use:** Repeated or clustered random access where reads jump back
  and forth across a working set that fits in ``block_size * maxblocks`` (for
  example, indexes, lookup tables, or chunked binary formats).
- **When to avoid:** Single-pass streaming (adds block-alignment over-fetching
  and LRU memory overhead), or unclustered single-touch random reads (use
  ``"none"`` instead).

``"background"``
~~~~~~~~~~~~~~~~

- **Class:** ``fsspec.caching.BackgroundBlockCache``
- **How it works:** Uses the same aligned LRU block cache as ``"blockcache"``
  (up to ``maxblocks`` blocks of ``block_size``), plus a dedicated
  single-worker ``ThreadPoolExecutor`` that pre-fetches the immediately
  following block in the background when it is not already cached.
- **Options:** Controlled by ``block_size`` (default 5 MiB) and
  ``cache_options={"maxblocks": 32}`` (default ``32``).
- **When to use:** Mostly sequential reads that also revisit recently read
  blocks, when you want bounded ``block_size * maxblocks`` memory and simple
  one-block-ahead prefetching instead of ``"adaptive"``'s dynamic concurrent
  prefetcher.
- **When to avoid:** Pure random reads (the speculatively prefetched next block
  is rarely used), or workloads that keep very large numbers of files open at
  once (each open file creates its own background worker thread).

``"first"``
~~~~~~~~~~~

- **Class:** ``fsspec.caching.FirstChunkCache``
- **How it works:** Lazily fetches and keeps only the first
  ``min(block_size, size)`` bytes of the file on the first read that starts
  before ``block_size``. All reads at or past ``block_size`` bypass the cache
  and fetch only the requested range (like ``"none"``).
- **Options:** Controlled by ``block_size`` (default 5 MiB). Takes no
  ``cache_options``.
- **When to use:** File formats whose header or index lives at the start of the
  file and is accessed repeatedly, while the rest of the file is read once or
  at random offsets. Set ``block_size`` just large enough to cover the header.
- **When to avoid:** Sequential streaming past the header (use ``"adaptive"``
  or ``"readahead"``), or formats whose metadata is stored in a footer at the
  end of the file (such as Parquet).

``"all"``
~~~~~~~~~

- **Class:** ``fsspec.caching.AllBytes``
- **How it works:** Eagerly downloads the entire object into memory during
  ``open()`` (unless pre-loaded bytes are passed via
  ``cache_options={"data": b"..."}``), and serves all subsequent reads directly
  from memory with no further GCS requests.
- **Options:** Optional ``cache_options={"data": bytes}``. ``block_size`` is
  not used.
- **When to use:** Small objects that will be read completely or sought across
  many times, where collapsing all reads into a single request avoids
  round-trip latency.
- **When to avoid:** Large objects or many simultaneously open files (risk of
  high memory usage or OOM, and ``open()`` blocks until the full download
  completes).

``"mmap"``
~~~~~~~~~~

- **Class:** ``fsspec.caching.MMapCache``
- **How it works:** Maps a sparse local file of length ``size`` into memory
  (using ``mmap``), tracking fetched aligned ``block_size`` blocks in a
  ``blocks`` set. Consecutive missing blocks are coalesced into a single range
  fetch. Intended primarily for POSIX systems.
- **Options:** Controlled by ``block_size`` (default 5 MiB) and
  ``cache_options``:

  - ``location`` (``str | None``, default ``None``): Path to the backing local
    file. When ``None``, an unnamed ``tempfile.TemporaryFile`` is used and
    removed on close.
  - ``blocks`` (``set[int] | None``, default ``None``): Optional set of block
    indices already populated in an existing ``location`` file.
  - ``multi_fetcher`` (callable or ``None``, default ``None``): Optional batch
    fetcher taking a list of ``(start, end)`` ranges.

- **When to use:** Repeated random access over a large object whose working set
  is larger than RAM, when fast local disk or SSD space is available.
- **When to avoid:** Environments with limited local/ephemeral disk space
  (non-sparse filesystems may allocate the full object size up front),
  non-POSIX platforms, or single-pass sequential reads.

``"parts"``
~~~~~~~~~~~

- **Class:** ``fsspec.caching.KnownPartsOfAFile``
- **How it works:** Serves reads strictly from a caller-supplied dictionary
  mapping ``(start, stop)`` byte-offset tuples to ``bytes`` (contiguous ranges
  are merged automatically). It does **not** fetch missing ranges from GCS:
  when ``strict=True``, or when a read starts outside any known range, it
  raises ``ValueError``; when ``strict=False`` (the default), gaps or trailing
  bytes after a known start are zero-padded.
- **Options:** ``cache_options={"data": {(start, stop): b"..."}, "strict": False}``.
  ``block_size`` is not used.
- **When to use:** Advanced integrations that have already pre-fetched the
  exact byte ranges they need and want to expose them through a file-like
  object without making further GCS calls.
- **When to avoid:** General-purpose file reading.

Recommendations: Which Cache Type to Use
----------------------------------------

- **Not sure, or reading sequentially / streaming large files:** Keep the
  default ``"adaptive"``. If peak memory is high across many workers or open
  files, lower ``max_prefetch_size`` (for example, 32–64 MiB).
- **Random, non-overlapping reads:** Use ``"none"``. Fixed readahead
  (``"readahead"``) wastes bandwidth and memory by fetching an extra
  ``block_size`` on every miss. While ``"adaptive"`` drops its prefetch buffer
  when a sequential streak breaks, ``"none"`` avoids background producer
  restarts and guarantees zero speculative bytes are fetched or retained.
- **Random reads that revisit the same regions (clustered/repeated):** Use
  ``"blockcache"`` sized to your working set (``block_size * maxblocks``), or
  ``"mmap"`` if the working set is larger than RAM and local disk is available.
- **Small sequential reads with a simple, fixed buffer (no background tasks):**
  Use ``"readahead"`` and tune ``block_size`` to trade off round-trips against
  memory. On Rapid/zonal or Rapid Cache Ultra buckets, consider
  ``"readahead_chunked"`` if your reads align cleanly with ``block_size``.
- **Forward-moving reads with minor jitter or short backward seeks:** Use
  ``"bytes"`` with the default ``trim=True``.
- **Mostly sequential reads that also revisit recent blocks:** Use
  ``"background"`` when you want bounded LRU memory with single-block
  background prefetching.
- **Repeatedly read file header followed by random body access:** Use
  ``"first"`` with ``block_size`` covering the header.
- **Small files read fully or repeatedly:** Use ``"all"``.
- **Format readers already issuing exact byte-range reads:** Use ``"none"`` to
  avoid double-buffering (or ``"parts"`` if you are supplying pre-fetched
  ranges yourself).

Additional Notes
----------------

- **Do not pass block size in cache options:** Pass ``block_size``
  directly to ``open()`` or ``GCSFileSystem()``. Unknown keys in
  ``cache_options`` raise ``TypeError`` when an explicit ``cache_type`` is
  used. (When ``"adaptive"`` is turned off via
  ``USE_EXPERIMENTAL_ADAPTIVE_PREFETCHING=false`` or
  ``use_experimental_adaptive_prefetching=False``, ``gcsfs`` falls back to
  ``"readahead"`` and drops ``cache_options``, since ``ReadAheadCache`` takes
  none.)
- **Interaction with concurrency:** For non-``"adaptive"`` caches, each
  cache miss fetches its range with ``GCSFile``'s ``concurrency`` setting
  (default ``4``, from ``DEFAULT_GCSFS_CONCURRENCY``). A fetch is only split
  into multiple concurrent requests when the range is large enough for at least
  two chunks of ``MIN_CHUNK_SIZE_FOR_CONCURRENCY`` (5 MiB each, i.e., 10 MiB or
  larger).
- **Close files promptly:** Always use ``with fs.open(...) as f:`` (or call
  ``f.close()``), especially with ``"adaptive"`` and ``"background"``, so
  background prefetch tasks, worker threads, and buffers are released promptly.
