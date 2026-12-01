# graphregistry/scripts/cleanup/cleanup_bak_files.py
# Find and delete every *.bak file under a root directory, with a dry-run mode
# that only previews the deletion. This is a standalone maintenance script: it
# imports nothing from the graphregistry package and touches no database; it
# uses rich purely for colored, emoji-decorated console output.
"""Delete every *.bak file under a directory tree, with a dry-run preview.

Usage (from the repository root):
    python scripts/cleanup/cleanup_bak_files.py                 # list, then delete after confirmation
    python scripts/cleanup/cleanup_bak_files.py --dry-run       # list only, delete nothing
    python scripts/cleanup/cleanup_bak_files.py -y              # list, then delete without asking
    python scripts/cleanup/cleanup_bak_files.py --root ./docs   # scan a custom root directory
"""
from __future__ import annotations
import argparse
import os
import sys
from pathlib import Path
from rich.console import Console
from rich.table import Table

# Shared rich console so banners, tables, and status lines all follow the same
# color, emoji, and wrapping behavior.
console = Console()

# Repository root assumed when --root is not given: this file lives in
# scripts/cleanup/, so two parents up is the project checkout.
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Non-hidden directory names that never hold real backups and are too bulky to
# walk: dependency installs, caches, and environment folders.
SKIP_DIRS = frozenset({"__pycache__", "node_modules", "venv"})

# Public Function: Parse the command-line options for one cleanup run.
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog        = "cleanup_bak_files.py",
        description = "Find and delete *.bak files under a directory tree (dry-run available).",
    )
    parser.add_argument("--root", metavar="PATH", default=str(PROJECT_ROOT), help="directory to scan (default: repository root)")
    parser.add_argument("-n", "--dry-run", action="store_true", help="preview the deletion without removing anything")
    parser.add_argument("-y", "--yes", action="store_true", help="delete without asking for confirmation")
    parser.add_argument("--include-hidden", action="store_true", help="also scan hidden dot-directories")
    return parser.parse_args()

# Helper Function: Render a byte count as a short human-readable size string.
def human_size(num_bytes: int) -> str:
    # Walk up the unit ladder while the value stays at or above one kilobyte
    # so the integer part never grows beyond three digits.
    size = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024.0 or unit == "TB":
            # Whole numbers for plain bytes, one decimal for larger units.
            return f"{int(size)} B" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024.0
    return f"{size:.1f} TB"

# Public Function: Walk the root tree and collect every *.bak file, sorted by path.
def find_bak_files(root: Path, include_hidden: bool) -> list[Path]:
    # Walk top-down so directories can be pruned in place before descent,
    # which keeps version-control metadata, virtualenvs, and caches out of
    # the scan instead of filtering their results afterwards.
    matches: list[Path] = []
    for current, dirnames, filenames in os.walk(root):
        # Prune directories we never want to enter: hidden dot-folders unless
        # the caller opted in, plus the well-known dependency/cache folders.
        dirnames[:] = sorted(
            d for d in dirnames
            if (include_hidden or not d.startswith(".")) and d not in SKIP_DIRS
        )
        # Collect every file carrying the .bak suffix, keeping the full path
        # so later deletion never depends on the caller's working directory.
        for filename in filenames:
            if filename.endswith(".bak"):
                matches.append(Path(current) / filename)
    return sorted(matches)

# Internal Function: Ask a yes/no confirmation question on the terminal.
def confirm(message: str) -> bool:
    # Render the question with rich so colors and emojis survive the prompt,
    # then accept Enter, y, or yes as consent and anything else as refusal.
    try:
        answer = console.input(f"{message} [dim]([green]Y[/]/[red]n[/])[/] ").strip().lower()
    except (EOFError, KeyboardInterrupt):
        # A closed or interrupted stdin must never count as consent.
        return False
    return answer in ("", "y", "yes")

# Public Function: Print the found backup files as a colored table and return the total size.
def print_inventory(paths: list[Path], root: Path, dry_run: bool) -> int:
    # Title reflects the mode so the operator always knows whether the listing
    # is a preview or the prelude to a real deletion.
    title = (
        "[yellow]:eyes: DRY-RUN — *.bak files found (nothing will be deleted)[/]"
        if dry_run else
        "[magenta]:mag: *.bak files found[/]"
    )
    table = Table(title=title, title_justify="left", header_style="bold magenta")
    table.add_column("Backup file", style="cyan")
    table.add_column("Size", justify="right", style="yellow")
    # One row per file, showing the path relative to the scan root so the
    # output stays readable even for deeply nested trees.
    total_bytes = 0
    for path in paths:
        # Sizes come from stat() so the summary reflects real disk usage.
        size = path.stat().st_size
        total_bytes += size
        table.add_row(f":page_facing_up: {path.relative_to(root)}", human_size(size))
    console.print(table)
    # Give the totals on their own line so they are easy to quote or pipe.
    console.print(f"[bold]:pushpin: Total: {len(paths)} file(s), {human_size(total_bytes)}[/]")
    return total_bytes

# Public Function: Orchestrate one backup-cleanup run and return the exit code.
def main() -> int:
    # Parse the options and resolve the scan root before touching the
    # filesystem, so bad input fails before any walking happens.
    args = parse_args()
    root = Path(args.root).resolve()
    if not root.is_dir():
        console.print(f"[bold red]:cross_mark: Root is not a directory: {root}[/]")
        return 2
    # Scan the tree and stop early with a friendly note when there is nothing
    # to clean, since an empty result is a success, not an error.
    console.rule("[bold magenta]:broom: Backup (*.bak) Cleaner[/]")
    hidden_note = " (hidden dirs included)" if args.include_hidden else ""
    console.print(f"[dim]:mag: Scanning [cyan]{root}[/]{hidden_note} …[/]")
    bak_files = find_bak_files(root=root, include_hidden=args.include_hidden)
    if not bak_files:
        console.print("[bold green]:sparkles: No *.bak files found — nothing to clean.[/]")
        return 0
    # Show the inventory and the total footprint so the operator can judge
    # the deletion before it happens.
    total_bytes = print_inventory(paths=bak_files, root=root, dry_run=args.dry_run)
    # Dry-run stops here by contract: the preview replaces the deletion.
    if args.dry_run:
        console.print("[bold yellow]:eyes: DRY-RUN — no files were deleted. Re-run without --dry-run to clean up.[/]")
        return 0
    # Interactive consent is required unless --yes was passed; any refusal or
    # unreadable stdin aborts the run without deleting anything.
    if not args.yes:
        question = (
            f"[bold yellow]:warning:  Delete [red]{len(bak_files)}[/] backup file(s) "
            f"([cyan]{human_size(total_bytes)}[/])?"
        )
        if not confirm(question):
            console.print("[bold red]:no_entry_sign: Aborted — nothing was deleted.[/]")
            return 0
    # Delete each file individually so one failure (permissions, a file that
    # vanished after the scan) cannot mask the outcome of the others.
    deleted = 0
    failed = 0
    for path in bak_files:
        try:
            path.unlink()
            deleted += 1
            console.print(f"  [green]:wastebasket: deleted[/] [dim]{path.relative_to(root)}[/]")
        except OSError as exc:
            failed += 1
            console.print(f"  [bold red]:cross_mark: failed[/] [dim]{path.relative_to(root)}[/] — {exc}")
    # Summarize the run; any failure must surface as a non-zero exit code so
    # callers and CI can detect a partial cleanup.
    if failed:
        console.print(f"[bold yellow]:warning: Done with errors — {deleted} deleted, {failed} failed.[/]")
        return 1
    console.print(f"[bold green]:white_check_mark: Deleted {deleted} backup file(s) — freed {human_size(total_bytes)}.[/]")
    console.print("[dim]:checkered_flag: Cleanup complete.[/]")
    return 0

# Script entry point: run the CLI when executed directly, forwarding the
# exit code to the shell.
if __name__ == "__main__":
    sys.exit(main())
