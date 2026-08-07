# Replay inputs

The synthetic workloads and their generators are MIT-licensed with the source. The seeded generator emits the complete read stream. The first mixes scans with expensive frequently reused objects. The second changes the working set and makes some large, rare objects expensive.

`wikimedia-top-2025-10-01.json` is the unmodified 56,241-byte response from the [Wikimedia Analytics API](https://wikimedia.org/api/rest_v1/metrics/pageviews/top/en.wikipedia/all-access/2025/10/01). The analytics dataset uses [CC0](https://dumps.wikimedia.org/other/pageviews/readme.html). SHA-256 is `5bb252b40a71d5d3fbefbf405a7512d6ef56e67115c9c13f1bc3f71e7e7d9980`. The generator weights requests using the top 512 daily counts. It assigns synthetic object sizes, costs, clocks, and ordering. This input measures the effect of observed popularity skew. It supplies no chronological request capture or observed origin cost.

`twitter-cluster052-get-prefix.csv` is derived from Twitter's anonymized production cache trace, March 2020 cluster 052, published by Twitter with Juncheng Yang, Yao Yue and Rashmi Vinayak's [OSDI paper](https://www.usenix.org/conference/osdi20/presentation/yang). The [pinned source](https://github.com/twitter/cache-trace/blob/1c503676d6972d4394a360e09162149a6c00f516/samples/2020Mar/cluster052) and derived data use [CC BY 4.0](https://github.com/twitter/cache-trace/blob/1c503676d6972d4394a360e09162149a6c00f516/LICENSE). Source SHA-256 is `f3f47903f0aad7a83260f5df63910c694da94ec7eee91bbde98cc34d46dabfe6`. Derived SHA-256 is `cbcb5a70ba39f24c17c905be4b4b0e25ee61a6bdc62778ab404c503f3fc9e0e1`.

The import keeps the first 24,000 GETs with value sizes from 0 to 16 KiB, stable-sorts by recorded second, and maps keys to integer identities. The excerpt spans raw timestamp seconds 0 through 2. Replay treats zero-byte values as missing, uses size changes as purge boundaries, and assigns synthetic costs and tenant buckets. The physical client IDs, original request TTLs, and non-GET operations are outside this projection. Run `python3 scripts/import_twitter.py SOURCE DERIVED` to reproduce the projection.

## CDN projections

The two new fixtures use [Juncheng Yang's cacheMon collection](https://github.com/cacheMon/cache_dataset/blob/1e53a27824a406b10948699d5eba4c40def90c11/README.md), distributed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The original contributors are Wikimedia and Meta. The projected files carry that license. The import keeps the first 64,000 eligible requests from each pinned compressed prefix, preserving order and relative time. It assigns sequential IDs on first appearance and flags size changes as hard purge boundaries. The replay assigns each fifth ID to beta and the rest to alpha.

- [Wikimedia 2019 text cache](https://wikitech.wikimedia.org/wiki/Data_Platform/Data_Lake/Traffic/Caching) spans 550 seconds and includes 52,690 distinct objects. The fixture keeps responses from 1 to 65,536 bytes. The recorded time to first byte, truncated to microseconds and clamped to 1 through 500,000, provides a cost proxy. It includes cache and network effects.
- [Meta March 2023 CDN, eag](https://cachelib.org/docs/Cache_Library_User_Guides/Cachebench_FB_HW_eval/) spans 1,981.027 seconds and includes 28,567 distinct objects. The fixture keeps operation 1 with no byte range and known object size from 1 to 65,536 bytes. The modeled cost is one plus the number of complete 128-byte units. Recorded cache outcomes and production TTLs are outside the projection.

Recreate the inputs with curl and zstd. The importer checks the exact 8 MiB compressed prefix before projecting complete records. It stops the decoder after the last required row.

```sh
curl -fsS --range 0-8388607 --max-filesize 8388608 \
  https://cache-datasets.s3.amazonaws.com/cache_dataset_txt/2019_wiki/wiki/2019/wiki.txt.2019.zst -o wiki.zst
curl -fsS --range 0-8388607 --max-filesize 8388608 \
  https://cache-datasets.s3.amazonaws.com/cache_dataset_txt/2023_metaCDN/reag0c01_20230315_20230322_0.2000.csv.zst -o meta.zst
python3 scripts/import_cdn.py wikimedia-cdn wiki.zst wiki-cdn.csv
python3 scripts/import_cdn.py meta-cdn meta.zst meta-cdn.csv
```

| Input | SHA-256 |
| --- | --- |
| Wikimedia compressed prefix | `98fcb0897251a37ee155eddd5940b2f74c038bd306dd5603f3d4e9c0d5f7c1e9` |
| Meta compressed prefix | `6aadd29e76e4579fc8df39bfea7d67e1fad5885ba7ab9850817ff88df7ee6cbd` |
| `wiki-cdn.csv` | `f8986a426e987f09f9332d089b911181a63a6b1af69babdc006fa7384a59284c` |
| `meta-cdn.csv` | `1090e9a70e318e5318d978f16f6962022e5aacacbfc534fdda4cced56f7fd293` |
