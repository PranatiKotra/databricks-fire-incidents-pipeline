param([Parameter(Mandatory=$true)][string]$SourceDirectory)
# Deterministic lossless crops: keep original SQL, results, status and graph pixels.
Add-Type -AssemblyName System.Drawing
$output=Join-Path $PSScriptRoot '..\docs\images'
New-Item -ItemType Directory -Path $output -Force | Out-Null
$captures=@(
  @{source='Screenshot 2026-01-22 172418.png';file='dlt-completed.png';crop=@(0,80,1120,760);note='Completed run status and both dependency graphs; workspace identity panel and unused toolbar excluded.'},
  @{source='Screenshot 2026-01-27 001524.png';file='batch-delta-created.png';crop=@(8,0,756,465);note='Delta table creation cell and output; outer margins trimmed.'},
  @{source='Screenshot 2026-01-27 015323.png';file='bronze-column-mapping.png';crop=@(5,15,615,397);note='Revised Bronze SQL with column mapping; outer margins trimmed.'}
)
$manifest=@()
foreach($capture in $captures){
  $source=Join-Path $SourceDirectory $capture.source
  $image=[Drawing.Bitmap]::FromFile($source)
  try {
    $c=$capture.crop; $rect=New-Object Drawing.Rectangle($c[0],$c[1],$c[2],$c[3])
    $cropped=$image.Clone($rect,$image.PixelFormat)
    try {$cropped.Save((Join-Path $output $capture.file),[Drawing.Imaging.ImageFormat]::Png)} finally {$cropped.Dispose()}
  } finally {$image.Dispose()}
  $manifest+=[ordered]@{file=$capture.file;source_filename=$capture.source;source_sha256=(Get-FileHash -LiteralPath $source -Algorithm SHA256).Hash.ToLower();crop_xywh=$capture.crop;sha256=(Get-FileHash -LiteralPath (Join-Path $output $capture.file) -Algorithm SHA256).Hash.ToLower();description=$capture.note}
}
$manifest | ConvertTo-Json -Depth 4 | Set-Content -LiteralPath (Join-Path $output 'manifest.json') -Encoding UTF8
