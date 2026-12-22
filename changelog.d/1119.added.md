`curl -fsSL https://krishiv.ai/install.sh | sh` (and `install.ps1` on Windows) installs the `krishiv` binary after
verifying its checksum, from release 0.3.1. The shell script also verifies the build attestation when the GitHub CLI
can, takes `--version`, `--dry-run` and `--uninstall`, and needs no `sudo`.
