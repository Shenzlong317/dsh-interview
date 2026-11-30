# Heading-aware chunking patch for dsh-knowledge
#   Makes the built-in chunker merge adjacent blocks that share the same markdown
#   heading (until the window budget), so one self-test question becomes one chunk.
#   Verified effect on this workspace: 41->23 / 78->36 / 89->32 chunks.
#   Requires a DSH restart (host plugins are loaded at startup).
# ASCII-only on purpose: PowerShell 5.1 reads files in the ANSI code page unless BOM.
$ErrorActionPreference = 'Stop'
$lib = Join-Path $env:USERPROFILE '.dsh\profiles\web\node_modules\dsh-knowledge\lib\knowledge'
$target = Join-Path $lib 'index.js'
if (-not (Test-Path $target)) { throw "not found: $target" }
$text = [IO.File]::ReadAllText($target)
if ($text.Contains('groupedByHeading')) { 'already patched - nothing to do'; exit 0 }

$old = '  return splitBlocks(source, { mergeSize: safeSize }).flatMap((block) => windowOrKeep(block.text, safeSize, safeOverlap, block.heading));'
if (-not $text.Contains($old)) { throw 'anchor line not found; upstream code changed, adapt this patch manually' }

$new = @'
  const splitInto = splitBlocks(source, { mergeSize: safeSize });
  const groupedByHeading = [];
  for (const block of splitInto) {
    const previous = groupedByHeading.at(-1);
    if (previous !== void 0 && previous.heading === block.heading && previous.text.length + 2 + block.text.length <= safeSize) {
      groupedByHeading[groupedByHeading.length - 1] = { ...previous, text: `${previous.text}

${block.text}` };
    } else {
      groupedByHeading.push({ ...block });
    }
  }
  return groupedByHeading.flatMap((block) => windowOrKeep(block.text, safeSize, safeOverlap, block.heading));
'@

Copy-Item $target "$target.bak-$(Get-Date -Format yyyyMMddHHmmss)" -Force
[IO.File]::WriteAllText($target, $text.Replace($old, $new), (New-Object Text.UTF8Encoding($false)))
'patched: ' + $target
'restart DSH, then rebuild the index of the affected documents'
