# Registration utilities

This directory owns maintained manual registration and transform entrypoints that run outside the package-driven notebook pipeline.

The scripts may orchestrate ANTs, FIJI/BigWarp, cluster jobs, and synchronization, but reusable scientific logic remains package-owned. Invoke these entrypoints from this directory; the former root compatibility names have been removed.

## Maintained entrypoints

- `ants_toRef.sh`: submit manifest-driven ANTs registration jobs. Flags: `--dry-run`, `--syn-only`, `--identity-init`, `--mem=<auto|NNG>`. `--mem=auto` gives each manifest row its own Slurm `--mem` from the larger of its fixed/moving voxel counts (0.3 GiB per Mvox × 1.5, tiers 32–384G; calibrated on 750 px DAPI and 2P pairs, 2026-11). Without `--mem`, `MEM` (default 256G) applies to every row.
- `applyTransform.py`: apply explicit or discovered ANTs transform chains.
- `bigwarp_loop.groovy`: apply reviewed FIJI/BigWarp landmarks.
- `sync.sh`: synchronize and canonicalize registration products.
