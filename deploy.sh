#!/bin/bash
#===============================================================================
# jio_infosec_dbx_pii_config_table_extracts - Deployment Script
# Supports: Linux / macOS
#===============================================================================

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
CYAN='\033[0;36m'
NC='\033[0m' # No Color

# Script directory
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo -e "${CYAN}"
echo "==============================================================================="
echo "  jio_infosec_dbx_pii_config_table_extracts - Deployment Script"
echo "==============================================================================="
echo -e "${NC}"

#-------------------------------------------------------------------------------
# Function: Get Databricks config file path
#-------------------------------------------------------------------------------
get_databricks_config_file() {
    if [[ -n "$DATABRICKS_CONFIG_FILE" ]]; then
        echo "$DATABRICKS_CONFIG_FILE"
    elif [[ -f "$HOME/.databrickscfg" ]]; then
        echo "$HOME/.databrickscfg"
    else
        echo ""
    fi
}

#-------------------------------------------------------------------------------
# Function: Read profiles from config file
#-------------------------------------------------------------------------------
read_profiles() {
    local config_file="$1"
    local profiles=()
    
    if [[ ! -f "$config_file" ]]; then
        echo -e "${RED}Error: Databricks config file not found at: $config_file${NC}"
        echo -e "${YELLOW}Run 'databricks configure' to set up your profiles.${NC}"
        exit 1
    fi
    
    # Extract profile names (section headers)
    while IFS= read -r line; do
        if [[ "$line" =~ ^\[(.+)\]$ ]]; then
            profiles+=("${BASH_REMATCH[1]}")
        fi
    done < "$config_file"
    
    echo "${profiles[@]}"
}

#-------------------------------------------------------------------------------
# Function: Get host for a profile
#-------------------------------------------------------------------------------
get_host_for_profile() {
    local config_file="$1"
    local profile="$2"
    local in_profile=false
    local host=""
    
    while IFS= read -r line; do
        if [[ "$line" =~ ^\[(.+)\]$ ]]; then
            if [[ "${BASH_REMATCH[1]}" == "$profile" ]]; then
                in_profile=true
            else
                in_profile=false
            fi
        elif $in_profile && [[ "$line" =~ ^host[[:space:]]*=[[:space:]]*(.+)$ ]]; then
            host="${BASH_REMATCH[1]}"
            break
        fi
    done < "$config_file"
    
    echo "$host"
}

#-------------------------------------------------------------------------------
# Main Script
#-------------------------------------------------------------------------------

# Get config file
CONFIG_FILE=$(get_databricks_config_file)

if [[ -z "$CONFIG_FILE" ]]; then
    echo -e "${RED}Error: Databricks config file not found.${NC}"
    echo -e "${YELLOW}Please run 'databricks configure' to set up your profiles.${NC}"
    exit 1
fi

echo -e "${BLUE}Config file: ${NC}$CONFIG_FILE"
echo ""

# Read all profiles
PROFILES_STR=$(read_profiles "$CONFIG_FILE")
IFS=' ' read -ra PROFILES <<< "$PROFILES_STR"

if [[ ${#PROFILES[@]} -eq 0 ]]; then
    echo -e "${RED}No profiles found in config file.${NC}"
    exit 1
fi

# Display available profiles
echo -e "${GREEN}Available Databricks Profiles:${NC}"
echo "-------------------------------------------------------------------------------"
printf "%-5s %-20s %s\n" "#" "Profile" "Host"
echo "-------------------------------------------------------------------------------"

for i in "${!PROFILES[@]}"; do
    profile="${PROFILES[$i]}"
    host=$(get_host_for_profile "$CONFIG_FILE" "$profile")
    printf "%-5s %-20s %s\n" "$((i+1))" "$profile" "$host"
done

echo "-------------------------------------------------------------------------------"
echo ""

# Prompt for profile selection
read -p "Select profile number [1-${#PROFILES[@]}]: " PROFILE_NUM

# Validate input
if ! [[ "$PROFILE_NUM" =~ ^[0-9]+$ ]] || [[ "$PROFILE_NUM" -lt 1 ]] || [[ "$PROFILE_NUM" -gt ${#PROFILES[@]} ]]; then
    echo -e "${RED}Invalid selection.${NC}"
    exit 1
fi

SELECTED_PROFILE="${PROFILES[$((PROFILE_NUM-1))]}"
SELECTED_HOST=$(get_host_for_profile "$CONFIG_FILE" "$SELECTED_PROFILE")

echo ""
echo -e "${CYAN}Selected Profile: ${NC}$SELECTED_PROFILE"
echo -e "${CYAN}Host URL:         ${NC}$SELECTED_HOST"
echo ""

# Target environment (prod only)
TARGET="prod"
echo -e "${CYAN}Target Environment: ${NC}$TARGET"
echo ""

# Prompt for table parameters (optional)
echo -e "${GREEN}Table Configuration (press Enter to use defaults):${NC}"
echo -e "${YELLOW}  Defaults: source=pii_tag_column_mapping, target=rs01_esprod.default.infosec_dbx_*${NC}"
echo ""
read -p "Source Table 1 [table name, default: pii_tag_column_mapping]: " SOURCE_TABLE_1
read -p "Source Table 2 [table name, default: pii_tag_mask_mapping]: " SOURCE_TABLE_2
read -p "Target Table 1 [catalog.schema.table]: " TARGET_TABLE_1
read -p "Target Table 2 [catalog.schema.table]: " TARGET_TABLE_2

# Build deployment command
DEPLOY_CMD="databricks bundle deploy -t $TARGET"

if [[ -n "$SOURCE_TABLE_1" ]]; then
    DEPLOY_CMD="$DEPLOY_CMD --var source_table_1=$SOURCE_TABLE_1"
fi
if [[ -n "$SOURCE_TABLE_2" ]]; then
    DEPLOY_CMD="$DEPLOY_CMD --var source_table_2=$SOURCE_TABLE_2"
fi
if [[ -n "$TARGET_TABLE_1" ]]; then
    DEPLOY_CMD="$DEPLOY_CMD --var target_table_1=$TARGET_TABLE_1"
fi
if [[ -n "$TARGET_TABLE_2" ]]; then
    DEPLOY_CMD="$DEPLOY_CMD --var target_table_2=$TARGET_TABLE_2"
fi

echo ""
echo -e "${YELLOW}===============================================================================${NC}"
echo -e "${YELLOW}  DEPLOYMENT SUMMARY${NC}"
echo -e "${YELLOW}===============================================================================${NC}"
echo -e "  Profile:       ${CYAN}$SELECTED_PROFILE${NC}"
echo -e "  Host:          ${CYAN}$SELECTED_HOST${NC}"
echo -e "  Target Env:    ${CYAN}$TARGET${NC}"
echo -e "  Directory:     ${CYAN}$SCRIPT_DIR${NC}"
echo ""
echo -e "${YELLOW}  Source Tables:${NC}"
echo -e "    Source 1:    ${CYAN}${SOURCE_TABLE_1:-pii_tag_column_mapping (default)}${NC}"
echo -e "    Source 2:    ${CYAN}${SOURCE_TABLE_2:-pii_tag_mask_mapping (default)}${NC}"
echo ""
echo -e "${YELLOW}  Target Tables:${NC}"
echo -e "    Target 1:    ${CYAN}${TARGET_TABLE_1:-rs01_esprod.default.infosec_dbx_pii_tag_column_mapping (default)}${NC}"
echo -e "    Target 2:    ${CYAN}${TARGET_TABLE_2:-rs01_esprod.default.infosec_dbx_pii_tag_mask_mapping (default)}${NC}"
echo ""
echo -e "  Command:"
echo -e "  ${BLUE}DATABRICKS_HOST=$SELECTED_HOST $DEPLOY_CMD${NC}"
echo -e "${YELLOW}===============================================================================${NC}"
echo ""

# Confirmation prompt
read -p "Do you want to proceed with deployment? (yes/no): " CONFIRM

if [[ "$CONFIRM" != "yes" && "$CONFIRM" != "y" && "$CONFIRM" != "Y" ]]; then
    echo -e "${YELLOW}Deployment cancelled.${NC}"
    exit 0
fi

echo ""
echo -e "${GREEN}Starting deployment...${NC}"
echo ""

# Change to script directory
cd "$SCRIPT_DIR"

# Set environment variable and run deployment
export DATABRICKS_HOST="$SELECTED_HOST"
export DATABRICKS_CONFIG_PROFILE="$SELECTED_PROFILE"

# Build var arguments
VAR_ARGS=""
if [[ -n "$SOURCE_TABLE_1" ]]; then
    VAR_ARGS="$VAR_ARGS --var source_table_1=$SOURCE_TABLE_1"
fi
if [[ -n "$SOURCE_TABLE_2" ]]; then
    VAR_ARGS="$VAR_ARGS --var source_table_2=$SOURCE_TABLE_2"
fi
if [[ -n "$TARGET_TABLE_1" ]]; then
    VAR_ARGS="$VAR_ARGS --var target_table_1=$TARGET_TABLE_1"
fi
if [[ -n "$TARGET_TABLE_2" ]]; then
    VAR_ARGS="$VAR_ARGS --var target_table_2=$TARGET_TABLE_2"
fi

# Run validation first
echo -e "${BLUE}Step 1: Validating bundle...${NC}"
if ! databricks bundle validate -t "$TARGET" $VAR_ARGS; then
    echo -e "${RED}Validation failed!${NC}"
    exit 1
fi

echo ""
echo -e "${BLUE}Step 2: Deploying bundle...${NC}"
if ! databricks bundle deploy -t "$TARGET" $VAR_ARGS; then
    echo -e "${RED}Deployment failed!${NC}"
    exit 1
fi

echo ""
echo -e "${GREEN}===============================================================================${NC}"
echo -e "${GREEN}  Deployment completed successfully!${NC}"
echo -e "${GREEN}===============================================================================${NC}"
echo ""
echo -e "To run the job:"
echo -e "  ${BLUE}DATABRICKS_HOST=$SELECTED_HOST databricks bundle run jio_infosec_dbx_pii_config_table_extracts -t $TARGET${NC}"
echo ""

