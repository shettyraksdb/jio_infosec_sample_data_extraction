#===============================================================================
# jio_infosec_dbx_pii_config_table_extracts - Deployment Script
# Supports: Windows PowerShell / PowerShell Core (Linux/macOS)
#===============================================================================

$ErrorActionPreference = "Stop"

# Script directory
$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path

Write-Host ""
Write-Host "===============================================================================" -ForegroundColor Cyan
Write-Host "  jio_infosec_dbx_pii_config_table_extracts - Deployment Script" -ForegroundColor Cyan
Write-Host "===============================================================================" -ForegroundColor Cyan
Write-Host ""

#-------------------------------------------------------------------------------
# Function: Get Databricks config file path
#-------------------------------------------------------------------------------
function Get-DatabricksConfigFile {
    if ($env:DATABRICKS_CONFIG_FILE) {
        return $env:DATABRICKS_CONFIG_FILE
    }
    
    # Try HOME first (works on Linux/macOS and Windows with PowerShell Core)
    if ($HOME) {
        $configPath = Join-Path $HOME ".databrickscfg"
        if (Test-Path $configPath) {
            return $configPath
        }
    }
    
    # Try USERPROFILE (Windows)
    if ($env:USERPROFILE) {
        $configPath = Join-Path $env:USERPROFILE ".databrickscfg"
        if (Test-Path $configPath) {
            return $configPath
        }
    }
    
    # Try ~ expansion
    $configPath = [System.IO.Path]::Combine([Environment]::GetFolderPath("UserProfile"), ".databrickscfg")
    if (Test-Path $configPath) {
        return $configPath
    }
    
    return $null
}

#-------------------------------------------------------------------------------
# Function: Read profiles from config file
#-------------------------------------------------------------------------------
function Read-DatabricksProfiles {
    param([string]$ConfigFile)
    
    $profiles = @()
    $content = Get-Content $ConfigFile
    
    foreach ($line in $content) {
        if ($line -match '^\[(.+)\]$') {
            $profiles += $Matches[1]
        }
    }
    
    return $profiles
}

#-------------------------------------------------------------------------------
# Function: Get host for a profile
#-------------------------------------------------------------------------------
function Get-HostForProfile {
    param(
        [string]$ConfigFile,
        [string]$Profile
    )
    
    $content = Get-Content $ConfigFile
    $inProfile = $false
    $hostUrl = ""
    
    foreach ($line in $content) {
        if ($line -match '^\[(.+)\]$') {
            if ($Matches[1] -eq $Profile) {
                $inProfile = $true
            } else {
                $inProfile = $false
            }
        }
        elseif ($inProfile -and $line -match '^host\s*=\s*(.+)$') {
            $hostUrl = $Matches[1].Trim()
            break
        }
    }
    
    return $hostUrl
}

#-------------------------------------------------------------------------------
# Main Script
#-------------------------------------------------------------------------------

# Get config file
$ConfigFile = Get-DatabricksConfigFile

if (-not $ConfigFile) {
    Write-Host "Error: Databricks config file not found." -ForegroundColor Red
    Write-Host "Please run 'databricks configure' to set up your profiles." -ForegroundColor Yellow
    exit 1
}

Write-Host "Config file: $ConfigFile" -ForegroundColor Blue
Write-Host ""

# Read all profiles
$Profiles = Read-DatabricksProfiles -ConfigFile $ConfigFile

if ($Profiles.Count -eq 0) {
    Write-Host "No profiles found in config file." -ForegroundColor Red
    exit 1
}

# Display available profiles
Write-Host "Available Databricks Profiles:" -ForegroundColor Green
Write-Host "-------------------------------------------------------------------------------"
Write-Host ("{0,-5} {1,-20} {2}" -f "#", "Profile", "Host")
Write-Host "-------------------------------------------------------------------------------"

for ($i = 0; $i -lt $Profiles.Count; $i++) {
    $profileName = $Profiles[$i]
    $hostUrl = Get-HostForProfile -ConfigFile $ConfigFile -Profile $profileName
    Write-Host ("{0,-5} {1,-20} {2}" -f ($i + 1), $profileName, $hostUrl)
}

Write-Host "-------------------------------------------------------------------------------"
Write-Host ""

# Prompt for profile selection
$ProfileNum = Read-Host "Select profile number [1-$($Profiles.Count)]"

# Validate input
if (-not ($ProfileNum -match '^\d+$') -or [int]$ProfileNum -lt 1 -or [int]$ProfileNum -gt $Profiles.Count) {
    Write-Host "Invalid selection." -ForegroundColor Red
    exit 1
}

$SelectedProfile = $Profiles[[int]$ProfileNum - 1]
$SelectedHost = Get-HostForProfile -ConfigFile $ConfigFile -Profile $SelectedProfile

Write-Host ""
Write-Host "Selected Profile: $SelectedProfile" -ForegroundColor Cyan
Write-Host "Host URL:         $SelectedHost" -ForegroundColor Cyan
Write-Host ""

# Target environment (prod only)
$Target = "prod"
Write-Host "Target Environment: $Target" -ForegroundColor Cyan
Write-Host ""

# Prompt for table parameters (optional)
Write-Host "Table Configuration (press Enter to use defaults):" -ForegroundColor Green
Write-Host "  Defaults: source=pii_tag_column_mapping, target=rs01_esprod.default.infosec_dbx_*" -ForegroundColor Yellow
Write-Host ""
$SourceTable1 = Read-Host "Source Table 1 [table name, default: pii_tag_column_mapping]"
$SourceTable2 = Read-Host "Source Table 2 [table name, default: pii_tag_mask_mapping]"
$TargetTable1 = Read-Host "Target Table 1 [catalog.schema.table]"
$TargetTable2 = Read-Host "Target Table 2 [catalog.schema.table]"
Write-Host ""
Write-Host "Run As Configuration (REQUIRED):" -ForegroundColor Green
Write-Host "  Enter user email (e.g., user@domain.com) or service principal ID (e.g., 12345678-aaaa-bbbb-cccc-1234567890ab)" -ForegroundColor Yellow
$RunAsIdentity = Read-Host "Run As Identity [required]"

if (-not $RunAsIdentity) {
    Write-Host "Error: Run As Identity is required." -ForegroundColor Red
    exit 1
}

# Detect if input is user email or service principal
$IsServicePrincipal = $false
$UuidPattern = '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$'
if ($RunAsIdentity -match $UuidPattern) {
    $IsServicePrincipal = $true
    Write-Host "  Detected: Service Principal" -ForegroundColor Cyan
} elseif ($RunAsIdentity -match '@') {
    $IsServicePrincipal = $false
    Write-Host "  Detected: User Email" -ForegroundColor Cyan
} else {
    Write-Host "Error: Invalid format. Enter email (user@domain.com) or UUID (12345678-aaaa-bbbb-cccc-1234567890ab)" -ForegroundColor Red
    exit 1
}

# Build deployment command
$DeployCmd = "databricks bundle deploy -t $Target"
$VarArgs = @()

if ($SourceTable1) {
    $VarArgs += "--var"
    $VarArgs += "source_table_1=$SourceTable1"
}
if ($SourceTable2) {
    $VarArgs += "--var"
    $VarArgs += "source_table_2=$SourceTable2"
}
if ($TargetTable1) {
    $VarArgs += "--var"
    $VarArgs += "target_table_1=$TargetTable1"
}
if ($TargetTable2) {
    $VarArgs += "--var"
    $VarArgs += "target_table_2=$TargetTable2"
}
if ($IsServicePrincipal) {
    $VarArgs += "--var"
    $VarArgs += "run_as_sp=$RunAsIdentity"
} else {
    $VarArgs += "--var"
    $VarArgs += "run_as_user=$RunAsIdentity"
}

Write-Host ""
Write-Host "===============================================================================" -ForegroundColor Yellow
Write-Host "  DEPLOYMENT SUMMARY" -ForegroundColor Yellow
Write-Host "===============================================================================" -ForegroundColor Yellow
Write-Host "  Profile:       $SelectedProfile" -ForegroundColor Cyan
Write-Host "  Host:          $SelectedHost" -ForegroundColor Cyan
Write-Host "  Target Env:    $Target" -ForegroundColor Cyan
Write-Host "  Directory:     $ScriptDir" -ForegroundColor Cyan
Write-Host ""
Write-Host "  Source Tables:" -ForegroundColor Yellow
$src1Display = if ($SourceTable1) { $SourceTable1 } else { "pii_tag_column_mapping (default)" }
$src2Display = if ($SourceTable2) { $SourceTable2 } else { "pii_tag_mask_mapping (default)" }
Write-Host "    Source 1:    $src1Display" -ForegroundColor Cyan
Write-Host "    Source 2:    $src2Display" -ForegroundColor Cyan
Write-Host ""
Write-Host "  Target Tables:" -ForegroundColor Yellow
$tgt1Display = if ($TargetTable1) { $TargetTable1 } else { "rs01_esprod.default.infosec_dbx_pii_tag_column_mapping (default)" }
$tgt2Display = if ($TargetTable2) { $TargetTable2 } else { "rs01_esprod.default.infosec_dbx_pii_tag_mask_mapping (default)" }
Write-Host "    Target 1:    $tgt1Display" -ForegroundColor Cyan
Write-Host "    Target 2:    $tgt2Display" -ForegroundColor Cyan
Write-Host ""
Write-Host "  Run As:" -ForegroundColor Yellow
$runAsType = if ($IsServicePrincipal) { "Service Principal" } else { "User" }
Write-Host "    Type:        $runAsType" -ForegroundColor Cyan
Write-Host "    Identity:    $RunAsIdentity" -ForegroundColor Cyan
Write-Host ""
Write-Host "  Command:"
Write-Host "  $DeployCmd $($VarArgs -join ' ')" -ForegroundColor Blue
Write-Host "===============================================================================" -ForegroundColor Yellow
Write-Host ""

# Confirmation prompt
$Confirm = Read-Host "Do you want to proceed with deployment? (yes/no)"

if ($Confirm -ne "yes" -and $Confirm -ne "y" -and $Confirm -ne "Y") {
    Write-Host "Deployment cancelled." -ForegroundColor Yellow
    exit 0
}

Write-Host ""
Write-Host "Starting deployment..." -ForegroundColor Green
Write-Host ""

# Change to script directory
Set-Location $ScriptDir

# Set environment variables
$env:DATABRICKS_HOST = $SelectedHost
$env:DATABRICKS_CONFIG_PROFILE = $SelectedProfile

# Update job YAML based on run_as type
$JobYamlPath = Join-Path $ScriptDir "resources/jio_infosec_dbx_pii_config_table_extracts_job.yml"
$JobYamlContent = Get-Content $JobYamlPath -Raw
$JobYamlBackup = $JobYamlContent

if ($IsServicePrincipal) {
    # Replace user_name with service_principal_name
    $JobYamlContent = $JobYamlContent -replace 'user_name: "\$\{var\.run_as_user\}"', 'service_principal_name: "${var.run_as_sp}"'
} else {
    # Ensure it's user_name (default)
    $JobYamlContent = $JobYamlContent -replace 'service_principal_name: "\$\{var\.run_as_sp\}"', 'user_name: "${var.run_as_user}"'
}

# Write updated YAML
Set-Content -Path $JobYamlPath -Value $JobYamlContent

# Run validation first
Write-Host "Step 1: Validating bundle..." -ForegroundColor Blue
try {
    $validateArgs = @("bundle", "validate", "-t", $Target) + $VarArgs
    & databricks @validateArgs
    if ($LASTEXITCODE -ne 0) { throw "Validation failed" }
}
catch {
    Write-Host "Validation failed!" -ForegroundColor Red
    # Restore original job YAML
    Set-Content -Path $JobYamlPath -Value $JobYamlBackup
    exit 1
}

Write-Host ""
Write-Host "Step 2: Deploying bundle..." -ForegroundColor Blue
try {
    $deployArgs = @("bundle", "deploy", "-t", $Target) + $VarArgs
    & databricks @deployArgs
    if ($LASTEXITCODE -ne 0) { throw "Deployment failed" }
}
catch {
    Write-Host "Deployment failed!" -ForegroundColor Red
    # Restore original job YAML
    Set-Content -Path $JobYamlPath -Value $JobYamlBackup
    exit 1
}

# Restore original job YAML
Set-Content -Path $JobYamlPath -Value $JobYamlBackup

Write-Host ""
Write-Host "===============================================================================" -ForegroundColor Green
Write-Host "  Deployment completed successfully!" -ForegroundColor Green
Write-Host "===============================================================================" -ForegroundColor Green
Write-Host ""
Write-Host "To run the job:"
if ($IsServicePrincipal) {
    Write-Host "  `$env:DATABRICKS_HOST='$SelectedHost'; databricks bundle run jio_infosec_dbx_pii_config_table_extracts -t $Target --var run_as_sp=$RunAsIdentity" -ForegroundColor Blue
} else {
    Write-Host "  `$env:DATABRICKS_HOST='$SelectedHost'; databricks bundle run jio_infosec_dbx_pii_config_table_extracts -t $Target --var run_as_user=$RunAsIdentity" -ForegroundColor Blue
}
Write-Host ""

