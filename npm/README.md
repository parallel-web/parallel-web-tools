# parallel-cli

npm wrapper for [parallel-cli](https://github.com/parallel-web/parallel-web-tools) — the CLI for the Parallel API.

The npm package requires Node.js 18 or later. It supports macOS and Linux on x64 and arm64, plus Windows on x64. On macOS and Linux, the installer also needs `unzip`.

## Try it without a global install

```bash
npx --yes parallel-web-cli@latest search --help
```

Set `PARALLEL_API_KEY` to run a search.

## Install

```bash
npm install -g parallel-web-cli
```

## Usage

```bash
parallel-cli --help
parallel-cli search "your query"
parallel-cli enrich input.csv --recipe company-info
parallel-cli monitor create "Track price changes for iPhone 16" --frequency 1d
```

## How it works

This package downloads the pre-built `parallel-cli` binary for your platform during `npm install`. The binary is fetched from [GitHub Releases](https://github.com/parallel-web/parallel-web-tools/releases).

### Supported platforms

- macOS (Apple Silicon / arm64)
- macOS (Intel / x64)
- Linux (x64)
- Linux (arm64)
- Windows (x64)

## Environment variables

| Variable | Description |
|---|---|
| `PARALLEL_CLI_SKIP_DOWNLOAD` | Set to `1` to skip the binary download during install |
| `GITHUB_TOKEN` | GitHub token to avoid rate limits when downloading |
| `PARALLEL_CLI_MIRROR` | Custom base URL for downloading binaries |

## License

MIT
