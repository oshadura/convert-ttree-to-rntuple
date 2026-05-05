#!/usr/bin/env python3
"""
TTree -> RNTuple conversion for AGC-style datasets.
Reads input file paths and treenames from a coffea FilesetSpec JSON.

Strategy:
  1. Convert TTree -> RNTuple into a LOCAL temp file (ROOT TFile write always works)
  2. xrdcp the temp file to the XRootD destination
  3. Delete the temp file

This avoids [3011] "Too many DFS write attempts" errors from Ceph/DFS-backed
XRootD servers that reject direct TFile writes over XRootD.

Adapted from: https://github.com/vepadulano/agc-convert-ttree-to-rntuple/blob/main/import.py

Usage:
    python convert_ttree_to_rntuple.py \
        --input dataset.json \
        --xrd-server xrootd-local.unl.edu:1094 \
        --xrd-basepath /store/user/oshadura/rntuple \
        --tmpdir /tmp/rntuple_staging \
        --xrd-server xrootd-local.unl.edu:1094 \
        --xrd-basepath /store/user/oshadura/rntuple
"""

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path, PurePosixPath

from dask.distributed import Client, as_completed


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def xrd_url(server: str, path: str) -> str:
    return f"root://{server}/{path}"


def xrdfs_mkdir(server: str, path: str) -> None:
    """Create directory (and parents) on XRootD server via xrdfs.
    Silently ignores [3018] 'file exists' — xrdfs mkdir has no -p equivalent
    that tolerates pre-existing directories.
    """
    cmd = ["xrdfs", server, "mkdir", "-p", path]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        # [3018] = directory already exists — not an error for our purposes
        if "[3018]" in result.stderr:
            return
        raise RuntimeError(
            f"xrdfs mkdir failed for {path!r} on {server!r}:\n"
            f"  stdout: {result.stdout.strip()}\n"
            f"  stderr: {result.stderr.strip()}"
        )


def xrdcp(src: str, dst: str, max_retries: int = 3, retry_delay: float = 15.0) -> None:
    """
    Copy a file with xrdcp, retrying on failure.
    src can be a local path or XRootD URL; dst is an XRootD URL.
    """
    for attempt in range(1, max_retries + 1):
        result = subprocess.run(
            ["xrdcp", "--silent", "--force", src, dst],
            capture_output=True, text=True,
        )
        if result.returncode == 0:
            return
        print(
            f"[pid {os.getpid()}] xrdcp attempt {attempt}/{max_retries} failed:\n"
            f"  {result.stderr.strip()}"
        )
        if attempt == max_retries:
            raise RuntimeError(
                f"xrdcp failed after {max_retries} attempts: {src} -> {dst}\n"
                f"{result.stderr.strip()}"
            )
        time.sleep(retry_delay * attempt)


# ---------------------------------------------------------------------------
# Core conversion
# ---------------------------------------------------------------------------

def import_single_file(
    treename: str,
    inputfile: str,
    output_url: str,
    tmpdir: str,
    compression_settings: int = 505,
    max_retries: int = 3,
    retry_delay: float = 15.0,
    timeout: int = 1800,
) -> None:
    """
    Convert a single TTree to RNTuple.

    Steps:
      1. Write RNTuple to a local temp file  (avoids XRootD DFS write errors)
      2. xrdcp temp file -> output_url
      3. Remove temp file

    Runs the ROOT conversion in a subprocess with a timeout so a stuck or
    crashing ROOT process can't hang the Dask worker indefinitely.

    Parameters
    ----------
    treename:
        Name of the TTree inside the ROOT file.
    inputfile:
        XRootD URL of the input .root file.
    output_url:
        Full XRootD URL of the destination .root file.
    tmpdir:
        Local directory for staging temp files.
    compression_settings:
        ROOT compression setting. Default 505 = ZSTD level 5.
    max_retries:
        Retry attempts for both the ROOT conversion and xrdcp steps.
    retry_delay:
        Base retry delay in seconds (multiplied by attempt number).
    timeout:
        Seconds before the ROOT conversion subprocess is killed. (default: 1800)
    """
    basename = PurePosixPath(inputfile).name
    print(f"[pid {os.getpid()}] {basename}\n    -> {output_url}")

    # Unique temp path per file to avoid collisions between concurrent workers
    tmp_path = Path(tmpdir) / f"{os.getpid()}_{basename}"
    tmp_path.parent.mkdir(parents=True, exist_ok=True)

    # Python code that runs in a subprocess to isolate ROOT from the Dask worker.
    # Arguments are passed via environment variables to avoid shell-quoting issues
    # with XRootD URLs.
    _CONVERT_SCRIPT = """
import os, sys, ROOT

inputfile          = os.environ["RNTUPLE_INPUT"]
treename           = os.environ["RNTUPLE_TREE"]
tmp_path           = os.environ["RNTUPLE_TMP"]
compression        = int(os.environ["RNTUPLE_COMPRESSION"])

importer = ROOT.Experimental.RNTupleImporter.Create(inputfile, treename, tmp_path)
wrtopts = importer.GetWriteOptions()
wrtopts.SetCompression(compression)
importer.SetWriteOptions(wrtopts)
importer.SetIsQuiet(True)
importer.Import()
"""

    def _run_convert(inputfile, treename, tmp_path, compression_settings, log_path, timeout=1800):
        """
        Spawn an OS subprocess to run the ROOT conversion.
        stdout+stderr (including C++ output) are captured to log_path.
        Using subprocess.run avoids the 'daemonic processes cannot have children'
        restriction that blocks multiprocessing.Process inside Dask workers.
        """
        env = os.environ.copy()
        env.update({
            "RNTUPLE_INPUT":       inputfile,
            "RNTUPLE_TREE":        treename,
            "RNTUPLE_TMP":         str(tmp_path),
            "RNTUPLE_COMPRESSION": str(compression_settings),
        })
        with open(log_path, "w") as log_fh:
            result = subprocess.run(
                [sys.executable, "-c", _CONVERT_SCRIPT],
                env=env,
                stdout=log_fh,
                stderr=log_fh,
                timeout=timeout,
            )
        return result.returncode

    log_path = Path(tmpdir) / f"{os.getpid()}_{basename}.log"

    def _read_log():
        """Read and return captured child output, if any."""
        try:
            content = log_path.read_text().strip()
            return content if content else "(no output captured)"
        except FileNotFoundError:
            return "(log file not created — child likely crashed before writing)"

    try:
        # ---- Step 1: convert to local temp file in an isolated subprocess ----
        for attempt in range(1, max_retries + 1):
            # Remove stale log from previous attempt
            if log_path.exists():
                log_path.unlink()

            try:
                exitcode = _run_convert(
                    inputfile, treename, tmp_path, compression_settings, log_path,
                    timeout=timeout,
                )
            except subprocess.TimeoutExpired:
                child_log = _read_log()
                print(
                    f"[pid {os.getpid()}] ROOT output for {basename} "
                    f"(attempt {attempt}):\n{child_log}"
                )
                raise RuntimeError(
                    f"ROOT conversion timed out after {timeout}s for {basename}"
                )

            # Always print captured output so it appears in Dask worker logs
            child_log = _read_log()
            print(
                f"[pid {os.getpid()}] ROOT output for {basename} "
                f"(attempt {attempt}):\n{child_log}"
            )

            if exitcode == 0:
                break  # success

            print(
                f"[pid {os.getpid()}] ROOT convert attempt {attempt}/{max_retries} "
                f"failed (exitcode={exitcode}) for {basename}"
            )
            if attempt == max_retries:
                raise RuntimeError(
                    f"ROOT conversion failed after {max_retries} attempts for {basename} "
                    f"(last exitcode={exitcode})"
                )
            time.sleep(retry_delay * attempt)

        # ---- Step 2: xrdcp local temp -> XRootD destination ----
        print(f"[pid {os.getpid()}] xrdcp {basename} -> {output_url}")
        xrdcp(str(tmp_path), output_url, max_retries=max_retries, retry_delay=retry_delay)

    finally:
        # ---- Step 3: always clean up temp file and log ----
        if tmp_path.exists():
            tmp_path.unlink()
        if log_path.exists():
            log_path.unlink()


# ---------------------------------------------------------------------------
# Task list construction
# ---------------------------------------------------------------------------

def build_task_list(dataset_json: dict, server: str, basepath: str):
    tasks = []
    xrd_dirs = set()

    for sample_name, sample_info in dataset_json.items():
        sample_dir = str(PurePosixPath(basepath) / sample_name)
        xrd_dirs.add(sample_dir)

        for input_url, treename in sample_info["files"].items():
            basename = PurePosixPath(input_url).name
            output_path = str(PurePosixPath(sample_dir) / basename)
            tasks.append((treename, input_url, xrd_url(server, output_path)))

    return tasks, sorted(xrd_dirs)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Convert AGC TTree dataset to RNTuple. "
            "Writes locally then xrdcp's to avoid DFS write errors."
        )
    )
    parser.add_argument(
        "--input", required=True, metavar="DATASET_JSON",
        help="Path to the coffea FilesetSpec JSON file.",
    )
    parser.add_argument(
        "--xrd-server", default="xrootd-local.unl.edu:1094", metavar="HOST:PORT",
        help="XRootD server for output files. (default: xrootd-local.unl.edu:1094)",
    )
    parser.add_argument(
        "--xrd-basepath", default="/store/user/oshadura/rntuple", metavar="PATH",
        help="Base path on the XRootD server.",
    )
    parser.add_argument(
        "--tmpdir", default=None, metavar="DIR",
        help=(
            "Local directory for staging converted files before xrdcp. "
            "Defaults to a system tempdir. Make sure it has enough space "
            "(one converted file per worker at a time)."
        ),
    )

    parser.add_argument(
        "--compression", type=int, default=505, metavar="SETTING",
        help="ROOT compression setting. 505 = ZSTD level 5. (default: 505)",
    )
    parser.add_argument(
        "--max-retries", type=int, default=3, metavar="N",
        help="Retry attempts per file on error. (default: 3)",
    )
    parser.add_argument(
        "--retry-delay", type=float, default=15.0, metavar="SECONDS",
        help="Base retry delay seconds (multiplied by attempt number). (default: 15)",
    )
    parser.add_argument(
        "--timeout", type=int, default=1800, metavar="SECONDS",
        help="Seconds before a ROOT conversion subprocess is killed. (default: 1800)",
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Print the task list and directories without converting.",
    )
    args = parser.parse_args()

    # Resolve tmpdir: use provided path, or system temp
    tmpdir = args.tmpdir or tempfile.mkdtemp(prefix="rntuple_staging_")
    Path(tmpdir).mkdir(parents=True, exist_ok=True)

    with open(args.input) as f:
        dataset_json = json.load(f)

    tasks, xrd_dirs = build_task_list(dataset_json, args.xrd_server, args.xrd_basepath)

    print(f"Found {len(tasks)} file(s) across {len(dataset_json)} sample(s).")
    print(f"Output server   : root://{args.xrd_server}")
    print(f"Output basepath : {args.xrd_basepath}")
    print(f"Staging tmpdir  : {tmpdir}")
    print()

    if args.dry_run:
        print("Directories to create:")
        for d in xrd_dirs:
            print(f"  {d}")
        print("\nConversion tasks:")
        for treename, src, dst in tasks:
            print(f"  [{treename}]  {PurePosixPath(src).name}\n    -> {dst}")
        return

    # Pre-create all output directories on the XRootD server
    print("Creating output directories on XRootD server...")
    for d in xrd_dirs:
        print(f"  mkdir -p {d}")
        xrdfs_mkdir(args.xrd_server, d)
    print()

    treenames, inputfiles, output_urls = zip(*tasks)

    client = Client("tls://localhost:8786")
    print(f"\nDask dashboard : {client.dashboard_link}")
    print(f"Submitting {len(tasks)} tasks...\n")

    futures = [
        client.submit(
            import_single_file,
            treename, input_url, output_url, tmpdir,
            args.compression, args.max_retries, args.retry_delay, args.timeout,
            pure=False,   # always re-run, never served from cache
            retries=2,    # if the worker dies (ROOT crash), retry on another worker
                          # before giving up — avoids infinite rescheduling
        )
        for treename, input_url, output_url in zip(treenames, inputfiles, output_urls)
    ]

    failed = []
    for i, future in enumerate(as_completed(futures), 1):
        try:
            future.result()
            print(f"[{i}/{len(tasks)}] done")
        except Exception as exc:
            print(f"[{i}/{len(tasks)}] FAILED: {exc}")
            failed.append(str(future.key))

    if failed:
        print(f"\n{len(failed)} file(s) failed:")
        for k in failed:
            print(f"  {k}")
    else:
        print("\nAll conversions finished.")

    # Clean up staging directory.
    # Per-file temp files are already deleted immediately after each xrdcp
    # (in the finally block in import_single_file), so this should just
    # remove an empty directory. If files remain, they indicate failed jobs.
    staging = Path(tmpdir)
    leftover = list(staging.rglob("*"))
    if leftover:
        print(f"\nWarning: {len(leftover)} leftover file(s) in {tmpdir} (likely failed conversions):")
        for f in sorted(leftover):
            print(f"  {f}")
        print("These have NOT been deleted — inspect and retry if needed.")
    else:
        staging.rmdir()
        print(f"Staging directory {tmpdir} cleaned up.")


if __name__ == "__main__":
    raise SystemExit(main())