# Full-screen capture after a 5 s countdown -> captures\capture_YYYYMMDD_HHMMSS.png
Add-Type -AssemblyName System.Windows.Forms, System.Drawing
Add-Type -Namespace W -Name U -MemberDefinition '[DllImport("user32.dll")] public static extern bool SetProcessDPIAware();'
[W.U]::SetProcessDPIAware() | Out-Null
for ($i = 5; $i -gt 0; $i--) { Write-Host "Capture dans $i s... place la fenetre a capturer au premier plan"; Start-Sleep 1 }
$b = [System.Windows.Forms.Screen]::PrimaryScreen.Bounds
$bmp = New-Object System.Drawing.Bitmap $b.Width, $b.Height
$g = [System.Drawing.Graphics]::FromImage($bmp)
$g.CopyFromScreen($b.Location, [System.Drawing.Point]::Empty, $b.Size)
New-Item -ItemType Directory -Force -Path "$PSScriptRoot\captures" | Out-Null
$f = "$PSScriptRoot\captures\capture_" + (Get-Date -Format 'yyyyMMdd_HHmmss') + ".png"
$bmp.Save($f, [System.Drawing.Imaging.ImageFormat]::Png)
Write-Host "Capture enregistree : $f"
