# PAW Multi-Branch Production Deployment Guide

**Server:** DigitalOcean (167.71.209.243)  
**OS:** Ubuntu  
**Architecture:** Multi-branch worktree deployment  
**Updated:** September 2025

## Overview

This guide covers the complete deployment of the PAW trading system's multi-branch architecture to a production server. The system consists of 5 main services running independently:

- **prod-datahub_manager** - Redis-based market data distribution (foundation)
- **prod-dashboard_manager** - Web monitoring dashboard (systemd service)
- **prod-pt-v0** - Paper trading with 14 strategies ($140K virtual)
- **prod-pt-v1** - Paper trading with 7 optimized strategies ($70K virtual)  
- **prod-rt-v1** - Live trading with 2 conservative strategies ($3K real) ⚠️

## Prerequisites

### Server Setup
```bash
# Update system packages
apt update && apt install -y git python3 python3-pip python3-venv redis-server tmux

# Start and enable Redis
systemctl start redis-server
systemctl enable redis-server

# Verify Redis is running
redis-cli ping
```

## Step 1: Repository Setup and Worktree Creation

### Clone Repository
```bash
cd ~/
git clone https://github.com/when2buy/paw-system.git
cd paw-system

# Rename to main for worktree structure
cd ~/
mv paw-system main
mkdir paw-system
mv main paw-system/
cd paw-system
```

### Create Production Worktrees
```bash
# Create worktrees for all production branches
cd ~/paw-system
git worktree add prod-datahub_manager origin/prod-datahub_manager
git worktree add prod-dashboard_manager origin/prod-dashboard_manager
git worktree add prod-pt-v0 origin/prod-pt-v0
git worktree add prod-pt-v1 origin/prod-pt-v1
git worktree add prod-rt-v1 origin/prod-rt-v1

# Verify structure
ls -la
# Should show: main/ prod-datahub_manager/ prod-dashboard_manager/ prod-pt-v0/ prod-pt-v1/ prod-rt-v1/
```

### Create Shared Virtual Environment
```bash
cd ~/paw-system

# Create shared venv for all branches
python3 -m venv paw-venv
source paw-venv/bin/activate

# Install dependencies (only needed once due to shared venv)
cd prod-datahub_manager
pip3 install -r requirements.txt
```

## Step 2: Infrastructure Deployment

### Deploy DataHub Manager (Foundation Service)
```bash
cd ~/paw-system/prod-datahub_manager
source ~/paw-system/paw-venv/bin/activate

# Configure environment
cp ../main/.env.example .env
# Edit .env with your credentials:
# - Supabase URL and key
# - SMTP settings for alerts  
# - PAW_INSTANCE_ID=prod-datahub_manager

# Create log directories
mkdir -p logs/engine logs/errors logs/orders logs/events

# Test Redis connectivity
python run_redis_tests.py

# Start DataHub in tmux
tmux new-session -s prod-datahub_manager
cd ~/paw-system/prod-datahub_manager
source ~/paw-system/paw-venv/bin/activate
python scripts/run_data_hub.py
# Detach: Ctrl+B then D
```

## Step 3: Trading Branches Deployment

### Deploy Paper Trading v0
```bash
cd ~/paw-system/prod-pt-v0

# Copy and configure environment
cp ../prod-datahub_manager/.env .env
sed -i 's/PAW_INSTANCE_ID=prod-datahub_manager/PAW_INSTANCE_ID=prod-pt-v0/' .env

# Create directories
mkdir -p logs/engine logs/errors logs/orders logs/events state/paper

# Start in tmux
tmux new-session -s prod-pt-v0
cd ~/paw-system/prod-pt-v0
source ~/paw-system/paw-venv/bin/activate
python scripts/run_paper_trading.py
# Detach: Ctrl+B then D
```

### Deploy Paper Trading v1
```bash
cd ~/paw-system/prod-pt-v1

# Copy and configure environment
cp ../prod-datahub_manager/.env .env
sed -i 's/PAW_INSTANCE_ID=prod-datahub_manager/PAW_INSTANCE_ID=prod-pt-v1/' .env

# Create directories
mkdir -p logs/engine logs/errors logs/orders logs/events state/paper

# Start in tmux
tmux new-session -s prod-pt-v1
cd ~/paw-system/prod-pt-v1
source ~/paw-system/paw-venv/bin/activate
python scripts/run_paper_trading.py
# Detach: Ctrl+B then D
```

### Deploy Live Trading v1 ⚠️
```bash
cd ~/paw-system/prod-rt-v1

# Copy and configure environment
cp ../prod-datahub_manager/.env .env
sed -i 's/PAW_INSTANCE_ID=prod-datahub_manager/PAW_INSTANCE_ID=prod-rt-v1/' .env

# Create directories
mkdir -p logs/engine logs/errors logs/orders logs/events state/live

# ⚠️ CRITICAL: Verify live trading configuration
# Check config/brokers.yaml has correct live API keys
# Check config/engine.yaml has eod_close_positions: true

# Start in tmux (⚠️ REAL MONEY)
tmux new-session -s prod-rt-v1
cd ~/paw-system/prod-rt-v1
source ~/paw-system/paw-venv/bin/activate
python scripts/run_live_trading.py
# Detach: Ctrl+B then D
```

## Step 4: Dashboard Deployment (Web Service)

### Deploy Dashboard as systemd Service
```bash
cd ~/paw-system/prod-dashboard_manager

# Copy and configure environment
cp ../prod-datahub_manager/.env .env
sed -i 's/PAW_INSTANCE_ID=prod-datahub_manager/PAW_INSTANCE_ID=prod-dashboard_manager/' .env

# Create systemd service file
sudo tee /etc/systemd/system/paw-dashboard.service > /dev/null <<EOF
[Unit]
Description=PAW Trading Dashboard
After=network.target

[Service]
Type=simple
User=root
WorkingDirectory=/root/paw-system/prod-dashboard_manager
Environment=PATH=/root/paw-system/paw-venv/bin:/usr/bin:/bin
ExecStart=/root/paw-system/paw-venv/bin/python -m paw.dashboard.app
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
EOF

# Enable and start dashboard service
sudo systemctl daemon-reload
sudo systemctl enable paw-dashboard
sudo systemctl start paw-dashboard

# Verify dashboard is running
sudo systemctl status paw-dashboard
# Dashboard accessible at: http://167.71.209.243:8050/
```

## Step 5: Verification and Monitoring

### Check All Services
```bash
# List all tmux sessions
tmux ls
# Should show: prod-datahub_manager, prod-pt-v0, prod-pt-v1, prod-rt-v1

# Check dashboard service
sudo systemctl status paw-dashboard

# Test Redis connectivity
redis-cli ping

# Access dashboard
curl http://localhost:8050/
```

### Monitor Individual Services
```bash
# Attach to specific trading session
tmux attach -t prod-pt-v0  # Paper trading v0
tmux attach -t prod-pt-v1  # Paper trading v1  
tmux attach -t prod-rt-v1  # Live trading ⚠️
tmux attach -t prod-datahub_manager  # DataHub

# Detach from tmux: Ctrl+B then D
```

### View Logs
```bash
# Dashboard logs
sudo journalctl -u paw-dashboard -f

# Trading logs (per branch)
tail -f ~/paw-system/prod-pt-v0/logs/engine/paw_engine.log
tail -f ~/paw-system/prod-rt-v1/logs/errors/paw_engine_error.log
```

## Step 6: Updates and Maintenance

### Updating Branches
```bash
# Pull updates for specific branch
cd ~/paw-system/prod-pt-v0
git pull origin prod-pt-v0

# Restart service after update
tmux kill-session -t prod-pt-v0
tmux new-session -d -s prod-pt-v0
tmux send-keys -t prod-pt-v0 "cd ~/paw-system/prod-pt-v0 && source ~/paw-system/paw-venv/bin/activate && python scripts/run_paper_trading.py" Enter

# For dashboard updates
cd ~/paw-system/prod-dashboard_manager  
git pull origin prod-dashboard_manager
sudo systemctl restart paw-dashboard
```

## Service Dependencies

**Start Order:**
1. Redis server (systemctl)
2. prod-datahub_manager (foundation for all others)
3. Trading branches (prod-pt-v0, prod-pt-v1, prod-rt-v1)
4. prod-dashboard_manager (monitoring)

**Stop Order:** Reverse of start order

## Access Points

- **Dashboard**: http://167.71.209.243:8050/
- **SSH Access**: `ssh root@167.71.209.243`
- **Redis**: localhost:6379
- **Logs**: `~/paw-system/*/logs/`
- **State**: `~/paw-system/*/state/`

## Security Considerations

### Live Trading Branch (prod-rt-v1)
- ⚠️ **Real capital at risk** - monitor continuously
- Always verify EOD closure is enabled
- Check position limits before deployment
- Use conservative strategies only
- Have emergency shutdown procedures ready

### API Key Management
- Store broker API keys in `config/brokers.yaml`
- Keep Supabase keys in `.env` files
- Never commit credentials to repository
- Use different API keys for each environment

## Troubleshooting

### Common Issues
```bash
# DataHub connection failed
redis-cli ping
systemctl status redis-server

# Strategy import errors
# Check strategy name references are updated:
grep -r "'zscore'" ~/paw-system/prod-*/tests/

# Dashboard not accessible
sudo systemctl status paw-dashboard
sudo journalctl -u paw-dashboard -f

# Trading session crashed
tmux attach -t prod-pt-v0  # Check for errors
tail -f ~/paw-system/prod-pt-v0/logs/errors/paw_engine_error.log
```

### Emergency Procedures
```bash
# Stop all trading immediately
tmux kill-session -t prod-rt-v1  # Stop live trading first
tmux kill-session -t prod-pt-v1
tmux kill-session -t prod-pt-v0
tmux kill-session -t prod-datahub_manager

# Stop dashboard
sudo systemctl stop paw-dashboard
```

## Multi-Tab Dashboard Usage

The dashboard now supports **session-level persistence**, allowing you to open multiple browser tabs with independent instance filtering:

- **Tab 1**: Filter to `prod-pt-v0` 
- **Tab 2**: Filter to `prod-pt-v1`
- **Tab 3**: Filter to `prod-rt-v1` 
- **Tab 4**: Show all instances

Each tab maintains its own state independently.

---

## Summary

This deployment creates a robust, production-ready PAW trading system with:

✅ **Fault-tolerant architecture** with independent services  
✅ **Scalable monitoring** with multi-tab dashboard  
✅ **Professional logging** and state management  
✅ **Automated restarts** for critical services  
✅ **Real-time market data** distribution  
✅ **Multi-strategy diversification** across risk levels  

The system is now ready for continuous operation with proper monitoring and maintenance procedures.