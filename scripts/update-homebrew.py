#!/usr/bin/env python3
"""Generate the Homebrew formula from a published release's checksums."""
import pathlib
import re
import sys

if len(sys.argv) != 4:
    sys.exit('usage: update-homebrew.py TAG CHECKSUMS OUTPUT')
tag, checksums_path, output_path = sys.argv[1:]
if not re.fullmatch(r'v\d+\.\d+\.\d+(?:-[0-9A-Za-z]+(?:[.-][0-9A-Za-z]+)*)?', tag):
    sys.exit('Homebrew releases require a version tag such as v1.0.0 or v1.0.0-beta1')
checksums = {}
for line in pathlib.Path(checksums_path).read_text().splitlines():
    digest, name = line.split(maxsplit=1)
    name = name.lstrip('*')
    if not re.fullmatch(r'[0-9a-f]{64}', digest) or name in checksums:
        sys.exit(f'invalid or duplicate checksum: {name}')
    checksums[name] = digest
platforms = ('darwin-arm64', 'darwin-amd64', 'linux-arm64', 'linux-amd64')
for platform in platforms:
    if f'partite-mcp-relay-{platform}.tar.gz' not in checksums:
        sys.exit(f'missing checksum for {platform}')

def entry(platform):
    name = f'partite-mcp-relay-{platform}.tar.gz'
    return f'url "https://github.com/partite-ai/mcptunnel/releases/download/{tag}/{name}"\n      sha256 "{checksums[name]}"'

formula = f'''class McpRelay < Formula
  desc "Serve an MCP server to a Partite mesh without opening a port"
  homepage "https://github.com/partite-ai/mcptunnel"
  version "{tag[1:]}"
  license "Apache-2.0"

  on_macos do
    on_arm do
      {entry('darwin-arm64')}
    end
    on_intel do
      {entry('darwin-amd64')}
    end
  end

  on_linux do
    on_arm do
      {entry('linux-arm64')}
    end
    on_intel do
      {entry('linux-amd64')}
    end
  end

  def install
    bin.install "partite-mcp-relay"
  end

  test do
    assert_match version.to_s, shell_output("#{{bin}}/partite-mcp-relay version")
  end
end
'''
path = pathlib.Path(output_path)
path.parent.mkdir(parents=True, exist_ok=True)
path.write_text(formula)
