# AGC TTree → RNTuple Conversion

Converts NanoAOD datasets from TTree to RNTuple format, reading inputs
from a [coffea FilesetSpec](https://coffeateam.github.io/coffea/) JSON and
writing outputs to an XRootD server.

## Why local staging?
Ceph-backed XRootD servers reject direct `TFile` writes over XRootD (`[3011]`).
The script converts to a local temp file first, then transfers with `xrdcp`.

## Usage

```bash
python convert_ttree_to_rntuple.py \
    --input fileset.json \
    --xrd-server xrootd-local.unl.edu:1094 \
    --xrd-basepath /store/user/AGC/IC_rntuple \
    --tmpdir /tmp/rntuple_staging \
    --workers 32
```

## Arguments

| Argument | Default | Description |
|---|---|---|
| `--input` | required | Path to FilesetSpec JSON |
| `--xrd-server` | `xrootd-local.unl.edu:1094` | XRootD output server |
| `--xrd-basepath` | `/store/user/oshadura/rntuple` | Base path on server |
| `--tmpdir` | system temp | Local staging directory |
| `--workers` | 32 | Parallel worker processes |
| `--compression` | 505 | ROOT compression (505 = ZSTD lvl 5) |
| `--max-retries` | 3 | Retries per file on error |
| `--retry-delay` | 15 | Base retry delay (seconds) |
| `--dry-run` | — | Preview tasks without converting |

## Requirements
- ROOT with RNTuple support (≥ 6.28)
- `xrdcp` / `xrdfs` in PATH
- XRootD read access to input files
- XRootD write access to output server
