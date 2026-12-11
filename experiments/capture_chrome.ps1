<#
  Mo URL trong Chrome cua nguoi dung (da dang nhap Airflow) va chup cua so Chrome thanh PNG.
    .\capture_chrome.ps1 -Url "http://localhost:8080/dags" -Out "experiments\screens\dags.png" [-Wait 6]
  Dung PrintWindow (PW_RENDERFULLCONTENT) nen chup duoc ca khi cua so bi che.
#>
param([string]$Url, [Parameter(Mandatory)][string]$Out, [int]$Wait = 6, [int]$CropTop = 0)
Add-Type -AssemblyName System.Drawing
Add-Type @"
using System; using System.Runtime.InteropServices;
public class W {
  [DllImport("user32.dll")] public static extern bool GetWindowRect(IntPtr h, out RECT r);
  [DllImport("user32.dll")] public static extern bool PrintWindow(IntPtr h, IntPtr hdc, uint f);
  [DllImport("user32.dll")] public static extern bool ShowWindow(IntPtr h, int c);
  [DllImport("user32.dll")] public static extern bool SetForegroundWindow(IntPtr h);
  [DllImport("user32.dll")] public static extern bool SetProcessDPIAware();
  public struct RECT { public int L, T, R, B; }
}
"@
[W]::SetProcessDPIAware() | Out-Null
$chrome = "C:\Program Files\Google\Chrome\Application\chrome.exe"
if (-not (Test-Path $chrome)) { $chrome = "C:\Program Files (x86)\Google\Chrome\Application\chrome.exe" }
if ($Url) { Start-Process $chrome $Url; Start-Sleep -Seconds $Wait }
$p = Get-Process chrome | Where-Object { $_.MainWindowHandle -ne 0 -and $_.MainWindowTitle } | Select-Object -First 1
if (-not $p) { throw "Khong tim thay cua so Chrome" }
$h = $p.MainWindowHandle
[W]::ShowWindow($h, 3) | Out-Null          # maximize
Start-Sleep -Milliseconds 800
$r = New-Object W+RECT; [W]::GetWindowRect($h, [ref]$r) | Out-Null
$w = $r.R - $r.L; $hh = $r.B - $r.T
$bmp = New-Object System.Drawing.Bitmap $w, $hh
$g = [System.Drawing.Graphics]::FromImage($bmp); $hdc = $g.GetHdc()
[W]::PrintWindow($h, $hdc, 2) | Out-Null
$g.ReleaseHdc($hdc); $g.Dispose()
if ($CropTop -gt 0) {
  $crop = $bmp.Clone((New-Object System.Drawing.Rectangle 8, $CropTop, ($w - 16), ($hh - $CropTop - 8)), $bmp.PixelFormat)
  $bmp.Dispose(); $bmp = $crop
}
New-Item -ItemType Directory -Force (Split-Path $Out) | Out-Null
$bmp.Save($Out, [System.Drawing.Imaging.ImageFormat]::Png); $bmp.Dispose()
"saved $Out ($w x $hh) title=$($p.MainWindowTitle)"
